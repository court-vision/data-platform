"""
A day's rankings as the flows service runs them (services/steps/morning_flow.py), against Postgres's run table:
what each look runs, and when the next one is, from the day's turn to the analyst's last try.
"""

import asyncio
from datetime import date, datetime, timedelta, timezone

import pytest
from freezegun import freeze_time

from core.locks import pipeline_lock
from db.base import db
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines.daily_rankings import Stored
from schemas.common import ApiStatus
from schemas.flows import Look
from schemas.pipeline import PipelineResult
from services.steps import morning_flow

pytestmark = pytest.mark.integration

DAY = date(2026, 3, 5)


def et(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 3, 5, hour, minute, tzinfo=timezone.utc) + timedelta(hours=5)


@pytest.fixture
def morning(integration_db, monkeypatch):
    """The morning's facts, and `run(at)`: looks from then until one has nothing to run at once."""
    PipelineRun.delete().execute()
    state = {"cv": 0, "espn": 0, "logs": True, "phase": "regular", "outcomes": {}, "ran": [], "analyst_ran": False,
             "tuning": None, "live": False}

    async def run_pipeline(name, options=None):
        status = state["outcomes"].get(name, ApiStatus.SUCCESS)
        state["ran"].append(name)
        if status != ApiStatus.SKIPPED:
            with db.connection_context():
                run = PipelineRun.start_run(name)
                run.mark_success(1) if status == ApiStatus.SUCCESS else run.mark_failed("no")
        if name == "daily_rankings":
            if status == ApiStatus.SUCCESS:
                state["cv"] = state["espn"] = 1
            elif state["outcomes"].get("espn_only"):
                state["cv"] = 1
        if name == "analyst" and status == ApiStatus.SUCCESS:
            state["analyst_ran"] = True
        return PipelineResult(status=status, message="said", started_at="")

    monkeypatch.setattr(morning_flow, "run_pipeline", run_pipeline)
    monkeypatch.setattr(morning_flow, "stored_on", lambda day: Stored(cv=state["cv"], espn=state["espn"]))
    monkeypatch.setattr(morning_flow, "get_season_phase", lambda day: state["phase"])
    monkeypatch.setattr(morning_flow.post_game, "last_nights_game_logs_stored", lambda day: state["logs"])
    monkeypatch.setattr(morning_flow.model_tuning, "next_run",
                        lambda since: state["tuning"] if state["tuning"] not in state["ran"] else None)
    monkeypatch.setattr(morning_flow.model_tuning, "went_live", lambda since: state["live"])
    monkeypatch.setattr(morning_flow.analyst, "due_reason", lambda season, day: "it ran" if state["analyst_ran"] else None)

    def run(at):
        for _ in range(12):
            with freeze_time(at):
                answer = asyncio.run(morning_flow.look(DAY, Look()))
            state.setdefault("answers", []).append(answer)
            if answer.due_at is None or answer.due_at > at:
                return answer
        raise AssertionError("the looks never rested")

    state["run"] = run
    yield state
    PipelineRun.delete().execute()


def test_a_morning_whose_box_scores_are_in(morning):
    answer = morning["run"](et(3, 15))
    assert morning["ran"] == ["live_projection", "daily_rankings", "model_score", "analyst"]
    assert answer.did == "nothing is left to do" and answer.due_at is None
    # Once the boards are in, and once the analyst's notes are
    assert [a.reprice for a in morning["answers"]] == [True, False, False, True]


def test_a_look_whose_answer_was_lost_has_the_engine_poked_by_the_next(morning):
    with freeze_time(et(3, 15)):
        for _ in range(3):                             # the boards, the scores and the analyst, none of them heard
            asyncio.run(morning_flow.look(DAY, Look()))
        assert [asyncio.run(morning_flow.look(DAY, Look())).reprice for _ in range(2)] == [True, True]


@pytest.mark.parametrize("live", [True, False])
def test_what_the_scores_call_for_comes_last_and_pokes_the_engine_only_with_new_numbers(morning, live):
    morning.update(tuning="model_trial", live=live)
    assert morning["run"](et(3, 15)).due_at is None
    assert morning["ran"] == ["live_projection", "daily_rankings", "model_score", "analyst", "model_trial"]
    [tuned] = [a for a in morning["answers"] if a.did.startswith("tuning")]
    assert tuned.reprice is live


def test_a_refit_does_not_wait_for_the_analyst_s_next_try(morning):
    morning.update(tuning="model_refit", outcomes={"analyst": ApiStatus.ERROR, "model_refit": ApiStatus.ERROR})
    assert morning["run"](et(3, 15)).due_at == et(4, 15)
    assert morning["ran"][3:] == ["analyst", "model_refit"]


def test_a_morning_that_stored_nothing_pokes_nobody(morning):
    morning["outcomes"] = {"live_projection": ApiStatus.ERROR}
    morning["run"](et(3, 15))
    assert not any(a.reprice for a in morning["answers"])


def test_it_waits_for_the_box_scores_until_10_and_then_builds_on_what_there_is(morning):
    morning["logs"] = False
    assert morning["run"](et(3, 15)).due_at == et(10)
    assert morning["ran"] == []                        # nothing is run to find that out
    morning["outcomes"] = {"live_projection": ApiStatus.ERROR}
    morning["run"](et(10))
    assert morning["ran"][:2] == ["live_projection", "daily_rankings"]


def test_the_night_brings_a_waiting_morning_forward(morning):
    morning["logs"] = False
    morning["run"](et(3, 15))
    morning["logs"] = True
    timer = morning_flow.timer(DAY, et(3, 40))
    assert (timer.object, timer.key, timer.due_at) == ("Morning", "2026-03-05", et(3, 40))
    assert morning_flow.timer(DAY, et(1, 2)).due_at == et(3, 15)     # box scores stored before the day has turned
    morning["run"](et(3, 40))
    assert morning["ran"][:2] == ["live_projection", "daily_rankings"]


def test_a_projection_that_failed_is_tried_again_in_15_minutes_and_stores_no_boards(morning):
    morning["outcomes"] = {"live_projection": ApiStatus.ERROR}
    assert morning["run"](et(3, 15)).due_at == et(3, 30)
    assert morning["ran"] == ["live_projection"]


def test_a_projection_another_run_is_building_is_left_five_minutes(morning):
    morning["outcomes"] = {"live_projection": ApiStatus.SKIPPED}
    assert morning["run"](et(3, 15)).due_at == et(3, 20)
    assert morning["ran"] == ["live_projection"]


def test_what_follows_the_boards_does_not_wait_for_espns_ranks(morning):
    morning["outcomes"] = {"daily_rankings": ApiStatus.ERROR, "espn_only": True}
    answer = morning["run"](et(3, 15))
    assert morning["ran"] == ["live_projection", "daily_rankings", "model_score", "analyst"]
    assert answer.due_at == et(3, 45) and answer.reprice     # the run that failed over the ranks said nothing
    morning["outcomes"] = {}
    assert morning["run"](et(3, 45)).due_at is None
    assert morning["ran"][4:] == ["live_projection", "daily_rankings"]


def test_the_analyst_has_three_tries_an_hour_apart(morning):
    morning["outcomes"] = {"analyst": ApiStatus.ERROR}
    assert morning["run"](et(3, 15)).due_at == et(4, 15)
    assert morning["run"](et(4, 15)).due_at == et(5, 15)
    assert morning["run"](et(5, 15)).due_at is None
    assert morning["ran"].count("analyst") == 3


def test_an_analyst_that_is_running_is_looked_at_again(morning):
    morning["cv"] = morning["espn"] = 1
    with freeze_time(et(4)):
        PipelineRun.start_run("model_score")
        PipelineRun.start_run("analyst")
    with pipeline_lock("analyst"):
        answer = morning["run"](et(4, 5))
    assert answer.due_at == et(4, 15) and morning["ran"] == []


def test_nothing_is_timed_past_11_at_night(morning):
    morning["outcomes"] = {"live_projection": ApiStatus.ERROR, "daily_rankings": ApiStatus.ERROR}
    assert morning["run"](et(22, 50)).due_at is None


@pytest.mark.parametrize("at, phase", [(et(3) + timedelta(days=1), "regular"), (et(4), "offseason")])
def test_a_day_that_is_over_or_out_of_season_has_nothing_to_do(morning, at, phase):
    morning["phase"] = phase
    assert morning["run"](at).due_at is None
    assert morning["ran"] == []
