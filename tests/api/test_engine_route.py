"""`POST /v1/internal/engine/reprice` (api/v1/engine.py), the dashboard's "Reprice now"."""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import engine
from cv_core import pipeline_auth
from core.settings import settings

pytestmark = pytest.mark.api

TOKEN = {"Authorization": "Bearer shared"}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(pipeline_auth, "PIPELINE_API_TOKEN", "shared")
    monkeypatch.setattr(settings, "restate_ingress_url", "http://restate:8080")
    app = FastAPI()
    app.include_router(engine.router, prefix="/v1/internal")
    return TestClient(app)


def _poke(monkeypatch, taken: bool) -> list[str]:
    said = []

    async def poke(why):
        said.append(why)
        return taken

    monkeypatch.setattr(engine.flows_client, "poke_engine", poke)
    return said


def test_it_pokes_the_engine(client, monkeypatch):
    said = _poke(monkeypatch, True)
    assert client.post("/v1/internal/engine/reprice", headers=TOKEN).status_code == 200
    assert said == ["asked from the dashboard"]


def test_one_restate_did_not_take_is_an_error(client, monkeypatch):
    _poke(monkeypatch, False)
    assert client.post("/v1/internal/engine/reprice", headers=TOKEN).status_code == 502


def test_without_an_ingress_it_says_so(client, monkeypatch):
    said = _poke(monkeypatch, True)
    monkeypatch.setattr(settings, "restate_ingress_url", None)
    assert client.post("/v1/internal/engine/reprice", headers=TOKEN).status_code == 503
    assert said == []


def test_it_takes_the_pipeline_token_only(client, monkeypatch):
    said = _poke(monkeypatch, True)
    assert client.post("/v1/internal/engine/reprice").status_code in (401, 403)
    assert client.post("/v1/internal/engine/reprice", headers={"Authorization": "Bearer other"}).status_code in (401, 403)
    assert said == []
