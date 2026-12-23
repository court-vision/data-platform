"""
POST /v1/internal/pipelines/pre-game on events: each team at its own time (backend migration 0073).

gofer sends a team's pre_game.due when its time comes; the route runs what the look says is
due on the teams named (daily actions before the lineup alert), answers when they have run, and
sets each team's next time (or drops it). A look at every team (a pre_game.due naming none, a
schedule change) only sets times. A time that cannot be written fails the call. The look itself
(services.pre_game_schedule) is faked here: these are contract tests for what the route does with it.
"""

import asyncio
import os
from datetime import date, datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient
from freezegun import freeze_time

from api.v1 import pipelines as pipelines_api
from db.models.nba.pipeline_batch import PipelineBatch
from cv_core.db.models.pipeline_run import PipelineRun
from services.pre_game_schedule import DAILY_ACTIONS, LINEUP_ALERTS, PRE_GAME_DUE, TeamLook

PATH = "/v1/internal/pipelines/pre-game"
DAY = date(2026, 12, 14)
NOW = datetime(2026, 12, 14, 21, 30, 1, tzinfo=timezone.utc)   # 4:30 PM ET
LATER = datetime(2026, 12, 14, 22, 30, tzinfo=timezone.utc)
TOMORROW = datetime(2026, 12, 15, 22, 0, tzinfo=timezone.utc)


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(pipelines_api.router, prefix="/v1/internal")
    list(iter_route_contexts(app.routes))
    return TestClient(app)


def _headers():
    return {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}


def _due(*teams, event_id=11):
    keys = {"teams": list(teams)} if teams else {}
    return {"id": event_id, "kind": PRE_GAME_DUE, "keys": keys, "at": "2026-12-14T21:00:00Z",
            "due_at": "2026-12-14T21:30:00Z"}


def _body(*events):
    return {"trigger": "event", "events": list(events)}


@pytest.fixture
def world(monkeypatch):
    """The look faked by team, the batch record and the run captured, nothing running."""

    class World:
        before: dict[int, TeamLook] = {}
        after: dict[int, TeamLook] = {}
        looks: list = []          # (team_ids, ran) of each look asked for
        runs: list = []           # the kwargs of each run
        batches: list = []
        running: set = set()
        outcomes: dict = {}       # a pipeline's status in the run (default success)

    w = World()
    w.before, w.after, w.looks, w.runs, w.batches, w.running, w.outcomes = {}, {}, [], [], [], set(), {}

    def fake_look(team_ids, now, ran=None):
        w.looks.append((None if team_ids is None else sorted(team_ids), ran))
        source = w.after if ran else w.before
        ids = sorted(source) if team_ids is None else sorted(team_ids)
        return [source.get(t, TeamLook(t)) for t in ids]

    async def same_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    async def fake_run(job_id, **kwargs):
        w.runs.append(kwargs)
        return {name: {"status": w.outcomes.get(name, "success")} for name in kwargs["pipeline_names"]}

    def fake_open(cls, category, nba_date, decision, reason, pipelines=None, job_id=None, forced=False,
                  alerted=False):
        w.batches.append({"category": category, "nba_date": nba_date, "decision": decision,
                          "pipelines": pipelines})
        return type("Row", (), {"id": len(w.batches)})()

    monkeypatch.setattr(pipelines_api, "run_in_db_thread", same_thread)
    monkeypatch.setattr(pipelines_api.pre_game_schedule, "look", fake_look)
    monkeypatch.setattr(pipelines_api, "_run_pipelines_background", fake_run)
    monkeypatch.setattr(PipelineBatch, "open", classmethod(fake_open))
    monkeypatch.setattr(PipelineRun, "is_running", classmethod(lambda cls, name, **kw: name in w.running))
    return w


def _post(client, body):
    with freeze_time(NOW):
        return client.post(PATH, headers=_headers(), json=body)


@pytest.mark.api
def test_a_due_team_runs_its_automations_in_order_then_gets_its_next_time(client, world, bus):
    world.before = {5: TeamLook(5, run=(DAILY_ACTIONS, LINEUP_ALERTS), day=DAY),
                    6: TeamLook(6, run=(LINEUP_ALERTS,), day=DAY)}
    world.after = {5: TeamLook(5, next_at=LATER, day=DAY), 6: TeamLook(6, next_at=TOMORROW, day=DAY)}

    response = _post(client, _body(_due(5), _due(6, event_id=12)))

    assert response.status_code == 200, response.text
    (run,) = world.runs
    assert run["pipeline_names"] == [DAILY_ACTIONS, LINEUP_ALERTS]
    assert run["options"] == {DAILY_ACTIONS: {"team_ids": [5]}, LINEUP_ALERTS: {"team_ids": [5, 6]}}
    assert run["nba_date"] == DAY
    assert world.looks == [([5, 6], None), ([5, 6], {5: (DAILY_ACTIONS, LINEUP_ALERTS), 6: (LINEUP_ALERTS,)})]
    assert bus.due(PRE_GAME_DUE) == [({"teams": [5]}, LATER), ({"teams": [6]}, TOMORROW)]
    (batch,) = world.batches
    assert (batch["category"], batch["decision"]) == ("pre_game", "dispatched")
    assert batch["pipelines"][LINEUP_ALERTS]["teams"] == [5, 6]


@pytest.mark.api
def test_a_team_with_nothing_due_gets_its_next_time_and_one_switched_off_drops_its_own(client, world, bus):
    world.before = {5: TeamLook(5, next_at=LATER, day=DAY)}

    response = _post(client, _body(_due(5), _due(9, event_id=12)))

    assert response.status_code == 200
    assert world.runs == [] and world.batches == []
    assert bus.due(PRE_GAME_DUE) == [({"teams": [5]}, LATER)]
    assert bus.cancelled(PRE_GAME_DUE) == [{"teams": [9]}]
    assert "Nothing due now" in response.json()["message"]


@pytest.mark.api
def test_a_look_at_every_team_only_sets_times(client, world, bus):
    """The migration's first look and a schedule change: the teams due now come back one by one."""
    world.before = {5: TeamLook(5, run=(DAILY_ACTIONS,), day=DAY), 6: TeamLook(6, next_at=LATER, day=DAY)}

    for body in (_body(_due()), _body({"id": 30, "kind": "schedule.changed",
                                       "keys": {"dates": ["2026-12-14"], "teams": [1610612759], "games": ["1"]}})):
        bus.clear()
        response = _post(client, body)
        assert response.status_code == 200
        assert world.runs == []
        assert sorted(bus.due(PRE_GAME_DUE), key=lambda d: d[0]["teams"]) == [
            ({"teams": [5]}, NOW), ({"teams": [6]}, LATER)]
    assert world.looks == [(None, None), (None, None)]


@pytest.mark.api
def test_a_time_that_cannot_be_written_fails_the_call(client, world, bus):
    world.before = {5: TeamLook(5, next_at=LATER, day=DAY)}
    bus.unwritable.add(PRE_GAME_DUE)

    response = _post(client, _body(_due(5)))

    assert response.status_code == 503
    assert "teams [5]" in response.json()["detail"]


@pytest.mark.api
def test_a_team_due_while_its_pipeline_runs_by_hand_looks_again_shortly(client, world, bus):
    world.before = {5: TeamLook(5, run=(LINEUP_ALERTS,), day=DAY)}
    world.running.add(LINEUP_ALERTS)

    response = _post(client, _body(_due(5)))

    assert response.status_code == 200
    assert world.runs == []
    assert bus.due(PRE_GAME_DUE) == [({"teams": [5]}, NOW + pipelines_api.PRE_GAME_BUSY_WAIT)]


@pytest.mark.api
def test_a_team_whose_run_never_started_looks_again_shortly(client, world, bus):
    """A by-hand run took the pipeline's lock between the check and the run: the run answered
    `skipped` without starting, so it is not a failure and the team does not lose its window."""
    world.before = {5: TeamLook(5, run=(LINEUP_ALERTS,), day=DAY)}
    world.after = {5: TeamLook(5, run=(LINEUP_ALERTS,), day=DAY)}
    world.outcomes = {LINEUP_ALERTS: "skipped"}

    response = _post(client, _body(_due(5)))

    assert response.status_code == 200
    assert world.looks[-1] == ([5], {5: ()})
    assert bus.due(PRE_GAME_DUE) == [({"teams": [5]}, NOW + pipelines_api.PRE_GAME_BUSY_WAIT)]


@pytest.mark.api
def test_only_what_ran_counts_as_tried_when_the_other_never_started(client, world, bus):
    """Daily actions ran and the alert never started: the look after is told only daily actions
    ran, and what it then finds due now (the alert) waits the short time, not the failure retry."""
    world.before = {5: TeamLook(5, run=(DAILY_ACTIONS, LINEUP_ALERTS), day=DAY)}
    world.after = {5: TeamLook(5, next_at=NOW, day=DAY)}
    world.outcomes = {LINEUP_ALERTS: "skipped"}

    response = _post(client, _body(_due(5)))

    assert response.status_code == 200
    assert world.looks[-1] == ([5], {5: (DAILY_ACTIONS,)})
    assert bus.due(PRE_GAME_DUE) == [({"teams": [5]}, NOW + pipelines_api.PRE_GAME_BUSY_WAIT)]


@pytest.mark.api
def test_a_team_settled_by_the_run_that_held_the_lock_keeps_its_next_time(client, world, bus):
    world.before = {5: TeamLook(5, run=(LINEUP_ALERTS,), day=DAY)}
    world.after = {5: TeamLook(5, next_at=TOMORROW, day=DAY)}
    world.outcomes = {LINEUP_ALERTS: "skipped"}

    response = _post(client, _body(_due(5)))

    assert response.status_code == 200
    assert bus.due(PRE_GAME_DUE) == [({"teams": [5]}, TOMORROW)]


@pytest.mark.api
def test_the_runner_answers_each_pipelines_outcome(monkeypatch):
    """What the pre-game route reads: a lock-skipped run is `skipped`, the others their status."""
    from schemas.pipeline import PipelineResult

    async def same_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    async def fake_run_pipeline(name, date_override=None, nba_date=None, options=None):
        status = "skipped" if name == LINEUP_ALERTS else "success"
        return PipelineResult(status=status, message=name, started_at="2026-12-14T21:30:00")

    monkeypatch.setattr(pipelines_api, "run_in_db_thread", same_thread)
    monkeypatch.setattr(pipelines_api, "_check_unmet_dependencies", lambda *args: [])
    monkeypatch.setattr(pipelines_api, "run_pipeline", fake_run_pipeline)

    async def run():
        job = await pipelines_api.get_job_manager().create_job(2)
        return await pipelines_api._run_pipelines_background(
            job.job_id, pipeline_names=[DAILY_ACTIONS, LINEUP_ALERTS], nba_date=DAY,
            options={DAILY_ACTIONS: {"team_ids": [5]}, LINEUP_ALERTS: {"team_ids": [5]}},
        )

    outcomes = asyncio.run(run())
    assert {name: o["status"] for name, o in outcomes.items()} == {DAILY_ACTIONS: "success", LINEUP_ALERTS: "skipped"}


@pytest.mark.api
def test_events_for_other_jobs_name_no_team(client, world, bus):
    response = _post(client, _body({"id": 4, "kind": "news.stored", "keys": {"items": [1]}}))
    assert response.status_code == 200
    assert world.looks == [] and list(bus) == []


@pytest.mark.api
def test_a_call_with_no_events_keeps_the_gated_sweep(client, world, monkeypatch):
    """By hand: every pre-game pipeline gates itself, as on the old 15-minute tick (no games: nothing)."""
    from cv_core.db.models.nba.games import Game

    monkeypatch.setattr(Game, "get_games_on_date", classmethod(lambda cls, d: []))
    with freeze_time(NOW):
        response = client.post(PATH, headers=_headers())
    assert response.status_code == 200
    assert "No games scheduled" in response.json()["message"]
    assert world.looks == []
