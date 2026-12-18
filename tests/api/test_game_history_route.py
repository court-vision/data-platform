"""POST /pipelines/game-history threads seasons and season types into the
pipeline; POST /pipelines/playoffs runs the bracket, then the postseason box scores."""

import asyncio
import os
from datetime import date, datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import pipelines as pipelines_api
from schemas.common import ApiStatus
from schemas.pipeline import PipelineResult

PATH = "/v1/internal/pipelines/game-history"


def _client() -> TestClient:
    app = FastAPI()
    app.include_router(pipelines_api.router, prefix="/v1/internal")
    return TestClient(app)


def _auth() -> dict:
    return {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}


class _Calls(list):
    """The runs asked for, plus `outcomes`: a pipeline's (status, message) when not a success."""

    outcomes: dict


@pytest.fixture
def run_calls(monkeypatch):
    calls = _Calls()
    outcomes = {}

    async def fake_run_pipeline(name, date_override=None, options=None):
        calls.append((name, options))
        status, message = outcomes.get(name, (ApiStatus.SUCCESS, f"{name} ok"))
        return PipelineResult(status=status, message=message, started_at="2026-10-12T00:00:00", records_processed=0)

    monkeypatch.setattr(pipelines_api, "run_pipeline", fake_run_pipeline)
    calls.outcomes = outcomes
    return calls


@pytest.mark.api
def test_seasons_and_types_reach_the_pipeline(run_calls):
    res = _client().post(f"{PATH}?seasons=2012-13&seasons=2013-14&season_types=playoffs", headers=_auth())
    assert res.status_code == 200 and res.json()["status"] == "success"
    assert run_calls == [("game_history", {"seasons": ["2012-13", "2013-14"], "season_types": ["playoffs"]})]


@pytest.mark.api
def test_no_seasons_means_this_seasons_postseason(run_calls):
    assert _client().post(PATH, headers=_auth()).status_code == 200
    assert run_calls == [("game_history", None)]


@pytest.mark.api
@pytest.mark.parametrize("query", [
    "seasons=2012",                          # not a season
    "seasons=2012-13&season_types=finals",   # not a season type
    "season_types=playoffs",                 # a type with no season
    "seasons=2012-14",                       # not one season
    "seasons=2011-12",                       # before the history (SEA, NJN have no alias)
])
def test_bad_input_is_refused_before_any_run(run_calls, query):
    assert _client().post(f"{PATH}?{query}", headers=_auth()).status_code == 422
    assert run_calls == []


@pytest.fixture
def started(monkeypatch):
    """What /playoffs starts in the background, run here once the response is back; its next look
    (`started.looks`), at `started.now`, after a regular season ending `started.last_regular`."""
    coros = _Started()
    coros.looks, coros.bus_up = [], True
    coros.now = datetime(2027, 4, 20, 6, 0, 1, tzinfo=timezone.utc)
    coros.last_regular = date(2027, 4, 11)

    def emit_due(kind, keys, at):
        coros.looks.append((kind, keys, at))
        return coros.bus_up

    monkeypatch.setattr(pipelines_api, "_start_in_background", coros.append)
    monkeypatch.setattr(pipelines_api.bus, "emit_due", emit_due)

    async def inline(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(pipelines_api, "run_in_db_thread", inline)
    monkeypatch.setattr(pipelines_api, "_calendar_now", lambda: coros.now)
    monkeypatch.setattr(pipelines_api, "_last_regular_night", lambda: coros.last_regular)
    return coros


class _Started(list):
    looks: list
    bus_up: bool
    now: datetime
    last_regular: date


PLAYOFFS_DUE = {"trigger": "event", "events": [{"id": 9, "kind": "playoffs.due", "keys": {},
                                                "due_at": "2027-04-20T06:00:00Z"}]}


@pytest.mark.api
def test_playoffs_answers_for_the_bracket_and_starts_the_postseason_load(run_calls, started):
    res = _client().post("/v1/internal/pipelines/playoffs", headers=_auth())
    assert res.status_code == 200 and res.json()["message"] == "playoff_bracket ok"
    assert run_calls == [("playoff_bracket", None)]

    asyncio.run(started[0])   # game_history, with no options: this season's postseason

    assert run_calls == [("playoff_bracket", None), ("game_history", None)]


@pytest.mark.api
def test_a_failed_postseason_load_does_not_change_the_bracket_answer(run_calls, started):
    run_calls.outcomes["game_history"] = (ApiStatus.ERROR, "NBA API timeout")
    body = _client().post("/v1/internal/pipelines/playoffs", headers=_auth()).json()
    assert body["status"] == "success"   # its own run row and alert carry the failure
    started[0].close()


@pytest.mark.api
def test_playoffs_on_its_due_event_runs_on_a_postseason_morning_and_looks_again_the_next(run_calls, started):
    res = _client().post("/v1/internal/pipelines/playoffs", headers=_auth(), json=PLAYOFFS_DUE)
    assert res.status_code == 200 and res.json()["message"] == "playoff_bracket ok"
    assert run_calls == [("playoff_bracket", None)] and len(started) == 1
    started[0].close()
    assert started.looks == [("playoffs.due", {}, datetime(2027, 4, 21, 6, 0, tzinfo=timezone.utc))]


@pytest.mark.api
def test_playoffs_on_its_due_event_in_season_runs_nothing_and_looks_at_the_first_postseason_morning(
        run_calls, started):
    started.now = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    due_now = {"trigger": "event", "events": [{"id": 9, "kind": "playoffs.due", "keys": {},
                                               "due_at": "2026-12-18T10:00:00Z"}]}
    res = _client().post("/v1/internal/pipelines/playoffs", headers=_auth(), json=due_now)
    assert res.status_code == 200 and res.json()["status"] == "skipped"
    assert run_calls == [] and started == []
    assert started.looks == [("playoffs.due", {}, datetime(2027, 4, 13, 6, 0, tzinfo=timezone.utc))]


@pytest.mark.api
def test_playoffs_next_look_that_cannot_be_written_asks_to_be_sent_again_before_running(run_calls, started):
    # Written first: the event sent again runs the bracket and the postseason load once
    started.bus_up = False
    assert _client().post("/v1/internal/pipelines/playoffs", headers=_auth(), json=PLAYOFFS_DUE).status_code == 503
    assert run_calls == [] and started == []


@pytest.mark.api
def test_playoffs_late_look_reads_the_morning_it_was_due(run_calls, started):
    # Due the morning after the window's last night (Apr 11 + 75 = Jun 25), delivered once that
    # morning has turned into the next NBA date: still that night's run
    started.now = datetime(2027, 6, 26, 12, 0, tzinfo=timezone.utc)
    late = {"trigger": "event", "events": [{"id": 9, "kind": "playoffs.due", "keys": {},
                                            "due_at": "2027-06-26T06:00:00Z"}]}
    res = _client().post("/v1/internal/pipelines/playoffs", headers=_auth(), json=late)
    assert res.status_code == 200 and res.json()["message"] == "playoff_bracket ok"
    started[0].close()
    # On time it would not have run: a look due that afternoon is past the window
    run_calls.clear()
    late["events"][0]["due_at"] = "2027-06-26T12:00:00Z"
    assert _client().post("/v1/internal/pipelines/playoffs", headers=_auth(), json=late).json()["status"] == "skipped"
    assert run_calls == []


@pytest.mark.api
def test_playoffs_by_hand_a_next_look_that_cannot_be_written_leaves_the_runs_answer(run_calls, started):
    started.bus_up = False
    res = _client().post("/v1/internal/pipelines/playoffs", headers=_auth())
    assert res.status_code == 200 and res.json()["message"] == "playoff_bracket ok"
    started[0].close()
