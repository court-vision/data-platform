"""
Poking the pricing engine (services/clients/flows_client.py): what goes to Restate, and that a poke that isn't taken
is said and never raised.
"""

import asyncio
import json
from datetime import date

import httpx
import pytest
from pydantic import SecretStr, ValidationError

from core.settings import Settings, settings
from cv_core.flows import SIGNATURE_HEADER, signature
from services.clients import flows_client

pytestmark = pytest.mark.unit

RESTATE = "http://restate.railway.internal:8080"


@pytest.fixture
def restate(monkeypatch):
    """Restate's ingress: it answers each request with the next of `answers`, and keeps what it was sent."""
    class Ingress:
        answers = [202]
        sent: list[httpx.Request] = []

    Ingress.sent = []

    def answer(request: httpx.Request) -> httpx.Response:
        Ingress.sent.append(request)
        said = Ingress.answers[min(len(Ingress.sent), len(Ingress.answers)) - 1]
        if isinstance(said, Exception):
            raise said
        return httpx.Response(said, json={"invocationId": "inv_1", "status": "Accepted"})

    real = httpx.AsyncClient
    monkeypatch.setattr(flows_client.httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(answer), **kw))
    monkeypatch.setattr(settings, "restate_ingress_url", RESTATE + "/")
    monkeypatch.setattr(settings, "pipeline_api_token", SecretStr("shared"))
    return Ingress


def poke(why: str = "a backfill") -> bool:
    return asyncio.run(flows_client.poke_engine(why))


def test_a_poke_goes_to_the_engine_object_signed_and_unwaited(restate):
    assert poke()
    (request,) = restate.sent
    assert (request.method, str(request.url)) == ("POST", f"{RESTATE}/Engine/nba/poke/send")
    assert json.loads(request.content) == {"why": "a backfill"}
    assert request.headers[SIGNATURE_HEADER] == signature("shared", "Engine", "nba", "poke", request.content)


def test_a_night_is_started_as_a_plan_of_its_own(restate):
    assert asyncio.run(flows_client.start_plan("backfill", date(2026, 12, 20), "asked for by hand"))
    (request,) = restate.sent
    assert request.url.raw_path == b"/Plan/backfill%2F2026-12-20/start/send"
    assert json.loads(request.content) == {"why": "asked for by hand"}
    assert request.headers[SIGNATURE_HEADER] == signature("shared", "Plan", "backfill/2026-12-20", "start", request.content)


def test_every_poke_has_a_key_of_its_own_and_a_resend_keeps_it(restate):
    restate.answers = [503, httpx.ConnectError("down"), 202]
    assert poke()
    first = {request.headers["idempotency-key"] for request in restate.sent}
    assert len(restate.sent) == 3 and len(first) == 1
    assert poke()
    assert restate.sent[-1].headers["idempotency-key"] not in first


@pytest.mark.parametrize("answers, sends", [([httpx.ReadTimeout("slow")], 3), ([502], 3), ([404], 1)])
def test_one_that_is_not_taken_is_said_and_not_raised(restate, answers, sends):
    restate.answers = answers
    assert not poke()
    assert len(restate.sent) == sends


def test_a_poke_that_cant_be_made_never_hides_the_callers_own_error(restate):
    restate.answers = [httpx.InvalidURL("no such address")]     # not one of httpx's HTTPErrors
    assert not poke()

    async def rebuild():
        async with flows_client.engine_told("a note was changed"):
            raise RuntimeError("the rebuild failed")

    with pytest.raises(RuntimeError, match="the rebuild failed"):
        asyncio.run(rebuild())


def test_nothing_is_sent_without_an_ingress(restate, monkeypatch):
    monkeypatch.setattr(settings, "restate_ingress_url", None)
    assert not flows_client.configured() and not poke()
    assert restate.sent == []


@pytest.mark.parametrize("url, taken", [(RESTATE, True), ("https://restate.railway.internal", False),
                                        ("http://restate.example.com", False)])
def test_on_railway_the_ingress_is_a_private_domain(url, taken):
    made = lambda: Settings(railway_environment_name="production", restate_ingress_url=url)  # noqa: E731
    if taken:
        assert made().restate_ingress_url == url
    else:
        with pytest.raises(ValidationError, match="RESTATE_INGRESS_URL"):
            made()
