"""POST /pipelines/news runs the feed and starts nothing after it (the store records news.to_read for
the items the reader reads, which cron-runner's news-claims job answers); POST /pipelines/news-claims, that job's route,
runs the reader only when it has something to ask, and answers when it is done."""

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


@pytest.mark.api
def test_a_news_tick_runs_the_feed_and_starts_nothing_after_it(runs, monkeypatch):
    def never():
        raise AssertionError("the news tick does not ask the reader's gate")

    monkeypatch.setattr(pipelines_api, "news_claims_idle_reason", never)
    res = _client().post(NEWS, headers=_auth())
    assert res.status_code == 200 and res.json()["message"] == "news_feed ran"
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
    assert _client().post(CLAIMS, headers=_auth()).json()["status"] == "success"   # awaited: cron-runner's answer
    assert runs["background"] == []
    _idle(monkeypatch, "nothing_unread")
    assert _client().post(f"{CLAIMS}?force=true", headers=_auth()).json()["status"] == "success"
    assert runs["ran"] == ["news_claims", "news_claims"]


@pytest.mark.api
def test_the_readers_route_requires_the_pipeline_token(runs, monkeypatch):
    _idle(monkeypatch, None)
    assert _client().post(CLAIMS).status_code in (401, 403)
    assert _client().post(CLAIMS, headers={"Authorization": "Bearer wrong"}).status_code in (401, 403)
    assert runs["ran"] == []
