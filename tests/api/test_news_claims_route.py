"""POST /pipelines/news runs the feed and starts nothing after it (the store records news.to_read for
the items the reader reads, which cron-runner's news-claims job answers); POST /pipelines/news-claims, that job's route,
runs the reader only when it has something to ask, and answers when it is done."""

import os
from datetime import datetime, timedelta, timezone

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

    def emit_due(kind, keys, at):
        calls["looks"].append((kind, keys, at))
        return True

    def cancel_due(kind, keys):
        calls["looks"].append((kind, keys, None))

    calls["looks"] = []
    monkeypatch.setattr(pipelines_api, "run_pipeline", fake_run_pipeline)
    monkeypatch.setattr(pipelines_api, "_start_in_background", fake_background)
    monkeypatch.setattr(pipelines_api, "run_in_db_thread", thread_hop)
    monkeypatch.setattr(pipelines_api.bus, "emit_due", emit_due)
    monkeypatch.setattr(pipelines_api.bus, "cancel_due", cancel_due)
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


def _ran(runs, records):
    async def fake_run_pipeline(name, date_override=None, options=None, nba_date=None):
        runs["ran"].append(name)
        return PipelineResult(status=ApiStatus.SUCCESS, message=f"{name} ran",
                              started_at="2026-12-18T10:00:00", records_processed=records)
    return fake_run_pipeline


@pytest.mark.api
def test_a_run_that_leaves_work_looks_again_soon_and_one_that_got_nowhere_later(runs, monkeypatch):
    """Its cap or time budget left pairs unasked (or a claim unwritten): news.to_read is set due for
    the reader itself, since the feed's next item it reads can be hours away. A run that asked
    nothing (a provider down, an item it can't ask about) waits longer, so it never spins."""
    _idle(monkeypatch, None)                                   # still something to ask after the run
    monkeypatch.setattr(pipelines_api, "run_pipeline", _ran(runs, 40))
    before = datetime.now(timezone.utc)
    _client().post(CLAIMS, headers=_auth())
    (kind, keys, at), = runs["looks"]
    assert (kind, keys) == ("news.to_read", {}) and timedelta(minutes=4) < at - before <= timedelta(minutes=6)
    runs["looks"].clear()
    monkeypatch.setattr(pipelines_api, "run_pipeline", _ran(runs, 0))
    _client().post(CLAIMS, headers=_auth())
    (kind, keys, at), = runs["looks"]
    assert timedelta(minutes=29) < at - before <= timedelta(minutes=31)


@pytest.mark.api
def test_a_run_that_leaves_nothing_drops_its_look_and_so_does_an_idle_call(runs, monkeypatch):
    state = {"reason": None}
    monkeypatch.setattr(pipelines_api, "news_claims_idle_reason", lambda: state["reason"])

    async def drains(name, date_override=None, options=None, nba_date=None):
        runs["ran"].append(name)
        state["reason"] = "nothing_unread"
        return PipelineResult(status=ApiStatus.SUCCESS, message="ran", started_at="2026-12-18T10:00:00",
                              records_processed=3)

    monkeypatch.setattr(pipelines_api, "run_pipeline", drains)
    _client().post(CLAIMS, headers=_auth())
    assert runs["looks"] == [("news.to_read", {}, None)]
    _client().post(CLAIMS, headers=_auth())                    # a look that finds nothing: skipped, dropped
    assert runs["ran"] == ["news_claims"] and runs["looks"] == [("news.to_read", {}, None)] * 2


@pytest.mark.api
def test_a_look_that_cannot_be_set_still_answers_the_run(runs, monkeypatch):
    _idle(monkeypatch, None)

    def broken(kind, keys, at):
        raise RuntimeError("bus down")

    monkeypatch.setattr(pipelines_api.bus, "emit_due", broken)
    res = _client().post(CLAIMS, headers=_auth())
    assert res.status_code == 200 and res.json()["status"] == "success"
