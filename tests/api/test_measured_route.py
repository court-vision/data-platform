"""
What our services measured (api/v1/measured.py): the page's question reaches moxie as it is, with our token and not the
person's sign-in, and moxie's answer reaches the page as it is.
"""

from __future__ import annotations

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

import main_public
from api.v1 import measured
from core import db_middleware
from core.settings import settings
from tests.dashboard_sign_in import signed_in

pytestmark = pytest.mark.api

ASKED = "/v1/dashboard/read/totals"
TROUBLE = {"title": "Unprocessable Entity", "status": 422, "detail": "that is too many to tell apart"}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(db_middleware, "needs_db", lambda path: False)
    return TestClient(main_public.app, base_url="https://data.courtvision.dev", raise_server_exceptions=False)


@pytest.fixture
def moxie(monkeypatch):
    """moxie, played: what it was asked, and what it answers."""
    class Moxie:
        asked: list[httpx.Request] = []
        answer: httpx.Response | Exception = httpx.Response(200, json={"totals": []})

        def __call__(self, request: httpx.Request) -> httpx.Response:
            self.asked.append(request)
            if isinstance(self.answer, Exception):
                raise self.answer
            return self.answer

    played, real = Moxie(), httpx.AsyncClient
    played.asked = []
    monkeypatch.setattr(measured.httpx, "AsyncClient", lambda **how: real(transport=httpx.MockTransport(played), **how))
    monkeypatch.setattr(settings, "metrics_url", "http://moxie.test:8080/")
    monkeypatch.setattr(settings, "metrics_token", SecretStr("moxie's own"))
    return played


def test_a_question_and_its_answer_go_through_as_they_are(client, moxie):
    asked = b'{"metrics": ["api.request"],  "since": "2026-12-01T00:00:00Z"}'
    answer = client.post(ASKED, content=asked, headers=signed_in())
    assert answer.status_code == 200 and answer.json() == {"totals": []}
    [request] = moxie.asked
    assert request.method == "POST" and str(request.url) == "http://moxie.test:8080/v1/read/totals"
    assert request.content == asked
    assert request.headers["authorization"] == "Bearer moxie's own"
    assert "cookie" not in request.headers


def test_what_moxie_refuses_reaches_the_page_as_it_said_it(client, moxie):
    moxie.answer = httpx.Response(422, json=TROUBLE)
    answer = client.post(ASKED, content=b"{}", headers=signed_in())
    assert answer.status_code == 422 and answer.json() == TROUBLE


@pytest.mark.parametrize("answer,says", [
    (httpx.Response(401), "refused the data platform's own token"),
    (httpx.ConnectError("refused"), "didn't answer"),
    (httpx.ReadTimeout("slow"), "didn't answer"),
])
def test_trouble_with_moxie_is_never_the_sign_ins(client, moxie, answer, says):
    """A 401 would send the person to sign in again, for nothing."""
    moxie.answer = answer
    got = client.post(ASKED, content=b"{}", headers=signed_in())
    assert got.status_code == 502 and says in got.json()["message"]


def test_only_the_four_reads_go_through_and_only_signed_in(client, moxie, monkeypatch):
    assert client.post("/v1/dashboard/read/points", content=b"{}").status_code == 401
    assert client.post("/v1/dashboard/read/timers", content=b"{}", headers=signed_in()).status_code == 422
    monkeypatch.setattr(settings, "metrics_url", None)
    assert client.post(ASKED, content=b"{}", headers=signed_in()).status_code == 503
    assert moxie.asked == []
