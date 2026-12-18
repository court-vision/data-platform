"""
POST /pipelines/preseason-market runs a chain: player-profiles, then the
market snapshot, then cv-projection. On cron-runner's preseason_market.due
(a body of events) it runs only inside the draft-prep window, without
player-profiles (its own clock), and either way writes its next look.

The order is the point. The snapshot can only attach ESPN's rank and line to a
player with an nba.players row, and a new player gets that row from
player-profiles — with profiles second, the first CV projection of 2026-27 was
published without the season's 13 rookies. Each link runs whatever the one
before it did.
"""

import os
from datetime import date, datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import pipelines as pipelines_api
from schemas.common import ApiStatus
from schemas.pipeline import PipelineResult

pytestmark = pytest.mark.api

PATH = "/v1/internal/pipelines/preseason-market"
CHAIN = ["player_profiles", "preseason_market", "cv_projection"]


def _client() -> TestClient:
    app = FastAPI()
    app.include_router(pipelines_api.router, prefix="/v1/internal")
    return TestClient(app)


def _auth() -> dict:
    return {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}


@pytest.fixture
def chain(monkeypatch):
    """Fake run_pipeline: records calls, and fails the pipelines named in `chain.failing`."""

    class Chain:
        def __init__(self):
            self.calls = []
            self.failing = set()
            self.logged = []

    state = Chain()

    async def fake_run_pipeline(name, date_override=None, options=None):
        state.calls.append((name, date_override, options))
        failed = name in state.failing
        return PipelineResult(
            status=ApiStatus.ERROR if failed else ApiStatus.SUCCESS,
            message=f"{name} {'failed' if failed else 'ok'}",
            started_at="2026-10-02T00:00:00",
            records_processed=0,
        )

    class RecordingLog:
        def info(self, event, **fields):
            state.logged.append((event, fields))

        warning = info

    def emit_due(kind, keys, at):
        state.looks.append((kind, keys, at))
        return state.bus_up

    state.looks, state.bus_up = [], True
    state.now = datetime(2026, 10, 2, 11, 0, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(pipelines_api, "run_pipeline", fake_run_pipeline)
    monkeypatch.setattr(pipelines_api, "log", RecordingLog())
    monkeypatch.setattr(pipelines_api.bus, "emit_due", emit_due)

    async def inline(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(pipelines_api, "run_in_db_thread", inline)
    monkeypatch.setattr(pipelines_api, "_calendar_now", lambda: state.now)
    return state


EVENTS = {"trigger": "event", "events": [{"id": 7, "kind": "preseason_market.due", "keys": {},
                                          "due_at": "2026-10-02T11:00:00Z"}]}


def _statuses(chain):
    events = [fields for event, fields in chain.logged if event == "preseason_chain_complete"]
    assert len(events) == 1
    return events[0]


def test_profiles_run_before_the_market_snapshot(chain):
    res = _client().post(PATH, headers=_auth())
    assert res.status_code == 200
    assert [name for name, _, _ in chain.calls] == CHAIN


def test_date_and_league_reach_the_right_links(chain):
    res = _client().post(f"{PATH}?date=2026-10-01&league_id=42", headers=_auth())
    assert res.status_code == 200
    assert chain.calls == [
        ("player_profiles", None, None),
        ("preseason_market", date(2026, 10, 1), {"league_id": 42}),
        ("cv_projection", date(2026, 10, 1), None),
    ]


def test_response_is_the_market_runs(chain):
    body = _client().post(PATH, headers=_auth()).json()
    assert body["status"] == "success" and body["message"] == "preseason_market ok"


@pytest.mark.parametrize("failing", CHAIN)
def test_every_link_runs_whatever_the_others_did(chain, failing):
    chain.failing = {failing}
    res = _client().post(PATH, headers=_auth())
    assert res.status_code == 200
    assert [name for name, _, _ in chain.calls] == CHAIN
    assert _statuses(chain) == {
        name: (ApiStatus.ERROR if name == failing else ApiStatus.SUCCESS) for name in CHAIN
    }
    # The cron-runner reads the market run's status, not the chain's.
    assert res.json()["status"] == ("error" if failing == "preseason_market" else "success")


def test_a_hand_call_writes_the_next_look_too(chain):
    assert _client().post(PATH, headers=_auth()).status_code == 200
    assert chain.looks == [("preseason_market.due", {}, datetime(2026, 10, 3, 11, 0, tzinfo=timezone.utc))]


def test_its_due_event_in_the_window_runs_the_two_without_profiles_and_looks_again_tomorrow(chain):
    res = _client().post(PATH, headers=_auth(), json=EVENTS)
    assert res.status_code == 200 and res.json()["message"] == "preseason_market ok"
    assert [name for name, _, _ in chain.calls] == ["preseason_market", "cv_projection"]
    assert _statuses(chain)["player_profiles"] == "own_clock"
    assert chain.looks == [("preseason_market.due", {}, datetime(2026, 10, 3, 11, 0, tzinfo=timezone.utc))]


def test_its_due_event_outside_the_window_runs_nothing_and_looks_at_the_next_opening(chain):
    chain.now = datetime(2026, 11, 1, 11, 0, 1, tzinfo=timezone.utc)
    due_now = {"trigger": "event", "events": [{"id": 8, "kind": "preseason_market.due", "keys": {},
                                               "due_at": "2026-11-01T11:00:00Z"}]}
    res = _client().post(PATH, headers=_auth(), json=due_now)
    assert res.status_code == 200 and res.json()["status"] == "skipped"
    assert chain.calls == []
    assert chain.looks == [("preseason_market.due", {}, datetime(2027, 8, 15, 11, 0, tzinfo=timezone.utc))]


def test_a_next_look_that_cannot_be_written_asks_to_be_sent_again_before_running(chain):
    # Written first: the event sent again runs the snapshot once
    chain.bus_up = False
    assert _client().post(PATH, headers=_auth(), json=EVENTS).status_code == 503
    assert chain.calls == []


def test_a_late_look_reads_the_day_it_was_due(chain):
    # Due on the window's last morning, delivered the next day
    chain.now = datetime(2026, 11, 1, 11, 0, 1, tzinfo=timezone.utc)
    late = {"trigger": "event", "events": [{"id": 7, "kind": "preseason_market.due", "keys": {},
                                            "due_at": "2026-10-31T11:00:00Z"}]}
    res = _client().post(PATH, headers=_auth(), json=late)
    assert res.status_code == 200 and res.json()["status"] == "success"
    assert [c[0] for c in chain.calls] == ["preseason_market", "cv_projection"]


def test_by_hand_a_next_look_that_cannot_be_written_leaves_the_runs_answer(chain):
    # The dashboard's Run: the work is done, and the pending look still holds
    chain.bus_up = False
    res = _client().post(PATH, headers=_auth())
    assert res.status_code == 200 and res.json()["status"] == "success"
    assert [c[0] for c in chain.calls] == ["player_profiles", "preseason_market", "cv_projection"]
    assert "preseason_next_look_not_set" in [event for event, _ in chain.logged]
