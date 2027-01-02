"""
A past night run again by hand: the dashboard's button (api/v1/by_hand.py), and the route it hands on to, which has the
durable flows do it (POST /v1/internal/pipelines/post-game). What is run is the plan's to say (services/steps/plans.py).
"""

import os
from datetime import date

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import by_hand, pipelines as pipelines_api
from services.steps import plans
from tests.dashboard_sign_in import signed_in

pytestmark = pytest.mark.api

PATH = "/v1/internal/pipelines/post-game"
NIGHT = date(2026, 12, 20)


@pytest.fixture
def asked(monkeypatch):
    """Ask for a night. `started` has what the flows were told, `taken` whether they have it, `refusal` why it can't be."""
    async def in_a_thread(fn, *args):
        return fn(*args)

    async def start_plan(plan, day, why):
        ask.started.append((plan, day))
        return ask.taken

    def ask(query=f"?date={NIGHT}"):
        return client.post(PATH + query, headers={"Authorization": f"Bearer {os.environ['PIPELINE_API_TOKEN']}"})

    ask.started, ask.taken, ask.refusal = [], True, None
    monkeypatch.setattr(pipelines_api, "run_in_db_thread", in_a_thread)
    monkeypatch.setattr(pipelines_api, "start_plan", start_plan)
    monkeypatch.setattr(plans, "no_backfill", lambda night: ask.refusal)
    app = FastAPI()
    app.include_router(pipelines_api.router, prefix="/v1/internal")
    client = TestClient(app)
    return ask


def test_a_night_is_handed_to_the_flows(asked):
    assert asked().status_code == 200
    assert asked.started == [("backfill", NIGHT)]


def test_one_that_cant_be_run_again_is_refused_in_words(asked):
    asked.refusal = "There were no games on 2026-12-20."
    answer = asked()
    assert (answer.status_code, answer.json()["detail"]) == (422, asked.refusal)
    assert asked("").status_code == 422         # which night is never guessed
    assert asked.started == []


def test_it_says_so_when_the_flows_couldnt_be_told(asked):
    asked.taken = False
    answer = asked()
    assert answer.status_code == 503 and "nothing was started" in answer.json()["detail"]


def test_the_button_hands_the_night_on(monkeypatch):
    sent = []

    def private(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))
        return httpx.Response(422, json={"detail": "There were no games on 2026-12-20."})

    real = httpx.AsyncClient
    monkeypatch.setattr(by_hand.httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(private), **kw))
    monkeypatch.setattr(by_hand.settings, "private_health_url", "http://private:8080/health")
    app = FastAPI()
    app.include_router(by_hand.router, prefix="/v1")
    answer = TestClient(app).post(f"/v1/dashboard/nights/{NIGHT}/run", headers=signed_in())
    assert sent == [f"http://private:8080{PATH}?date=2026-12-20"]
    assert (answer.status_code, answer.json()["detail"]) == (422, "There were no games on 2026-12-20.")
