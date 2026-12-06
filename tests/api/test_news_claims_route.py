"""POST /pipelines/news starts the news-claims reader when it has something to ask, and never
fails over it; POST /pipelines/news-claims gates on the same question and runs only then."""

import asyncio
import os

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import pipelines as pipelines_api
from schemas.common import ApiStatus
from schemas.pipeline import PipelineResult

NEWS = "/v1/internal/pipelines/news"
CLAIMS = "/v1/internal/pipelines/news-claims"


def _client() -> TestClient:
    app = FastAPI()
    app.include_router(pipelines_api.router, prefix="/v1/internal")
    return TestClient(app)


def _auth() -> dict:
    return {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}


@pytest.fixture
def runs(monkeypatch):
    """The pipelines run in the request, and the ones started in the background."""
    calls = {"ran": [], "background": []}

    async def fake_run_pipeline(name, date_override=None, options=None, nba_date=None):
        calls["ran"].append(name)
        return PipelineResult(status=ApiStatus.SUCCESS, message=f"{name} ran",
                              started_at="2026-12-04T00:40:00", records_processed=3)

    def fake_background(coro):
        calls["background"].append(coro)

    async def thread_hop(fn, *args, **kwargs):
        # run_in_db_thread without the connection: the gate is faked, and these tests have no database
        return fn(*args, **kwargs)

    monkeypatch.setattr(pipelines_api, "run_pipeline", fake_run_pipeline)
    monkeypatch.setattr(pipelines_api, "_start_in_background", fake_background)
    monkeypatch.setattr(pipelines_api, "run_in_db_thread", thread_hop)
    return calls


def _idle(monkeypatch, reason):
    def idle_reason():
        if isinstance(reason, Exception):
            raise reason
        return reason
    monkeypatch.setattr(pipelines_api, "news_claims_idle_reason", idle_reason)


def _started(runs) -> list[str]:
    """The background coroutines, run to their end: the names they ran."""
    before = len(runs["ran"])
    for coro in runs["background"]:
        asyncio.run(coro)
    return runs["ran"][before:]


@pytest.mark.api
def test_a_news_tick_starts_the_reader_when_an_item_is_unread(runs, monkeypatch):
    _idle(monkeypatch, None)
    res = _client().post(NEWS, headers=_auth())
    assert res.status_code == 200 and res.json()["message"] == "news_feed ran"
    assert runs["ran"] == ["news_feed"]              # the response is the feed's own; the reader is not awaited
    assert _started(runs) == ["news_claims"]


@pytest.mark.api
@pytest.mark.parametrize("reason", ["no_key", "switched_off", "month_cap_reached", "nothing_unread", "table_missing",
                                    "held_after_http_402"])
def test_a_news_tick_starts_nothing_when_the_reader_is_idle(runs, monkeypatch, reason):
    _idle(monkeypatch, reason)
    res = _client().post(NEWS, headers=_auth())
    assert res.status_code == 200 and res.json()["status"] == "success"
    assert runs["ran"] == ["news_feed"] and runs["background"] == []


@pytest.mark.api
def test_a_gate_that_cannot_be_read_never_fails_the_news_tick(runs, monkeypatch):
    _idle(monkeypatch, RuntimeError('relation "nba.news_claims" does not exist'))
    res = _client().post(NEWS, headers=_auth())
    assert res.status_code == 200 and res.json()["status"] == "success"
    assert runs["ran"] == ["news_feed"] and runs["background"] == []


@pytest.mark.api
def test_the_readers_own_route_skips_an_idle_tick_and_says_why(runs, monkeypatch):
    _idle(monkeypatch, "no_key")
    res = _client().post(CLAIMS, headers=_auth())
    assert res.status_code == 200
    assert res.json() == {"status": "skipped", "message": "Nothing to ask (no_key)", "data": None}
    assert runs["ran"] == []


@pytest.mark.api
def test_the_readers_own_route_runs_it_when_due_or_forced(runs, monkeypatch):
    _idle(monkeypatch, None)
    assert _client().post(CLAIMS, headers=_auth()).json()["status"] == "success"
    _idle(monkeypatch, "nothing_unread")
    assert _client().post(f"{CLAIMS}?force=true", headers=_auth()).json()["status"] == "success"
    assert runs["ran"] == ["news_claims", "news_claims"]


@pytest.mark.api
def test_the_readers_route_requires_the_pipeline_token(runs, monkeypatch):
    _idle(monkeypatch, None)
    assert _client().post(CLAIMS).status_code in (401, 403)
    assert _client().post(CLAIMS, headers={"Authorization": "Bearer wrong"}).status_code in (401, 403)
    assert runs["ran"] == []
