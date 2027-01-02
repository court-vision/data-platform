"""
The plans as data (services/steps/plans.py): what a night and a morning have to run, and the four words of one run. That
each is run once, in its order and at its time is the flow's (gofer's internal/flows/plan.go).
"""

import asyncio
from datetime import date, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from pipelines import PIPELINE_REGISTRY, get_pipelines_by_category
from pipelines.config import PipelineCategory
from schemas.common import ApiStatus
from schemas.flows import RunAnswer, RunPipeline, Timer
from schemas.pipeline import PipelineResult
from services.steps import flow_timers, plan_times, plans
from services.facts import model_tuning, nights, schedule_change

pytestmark = pytest.mark.unit

NIGHT = date(2026, 3, 4)
SOON = datetime(2026, 3, 5, 8, 30, tzinfo=timezone.utc)
NEXT_TURN = Timer(object="Calendar", key="day-turn", due_at=SOON)


def _names(plan):
    return [config.name for config in plans.pipelines_of(plan)]


def test_every_post_game_pipeline_is_in_the_nights_plan_once():
    assert _names("night") == [cls.config.name for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)]


def test_the_mornings_plan_is_the_rankings():
    assert sorted(_names("morning")) == ["analyst", "daily_rankings", "live_projection", "model_score"]


@pytest.mark.parametrize("plan", ["night", "morning"])
def test_what_a_step_comes_after_is_in_its_plan_and_never_comes_after_it(plan):
    after = {config.name: set(config.depends_on) for config in plans.pipelines_of(plan)}
    assert set().union(*after.values()) <= set(after)
    while after:
        free = {name for name, before in after.items() if not before & set(after)}
        assert free, f"these wait for each other: {sorted(after)}"
        after = {name: before for name, before in after.items() if name not in free}


def test_a_plan_says_what_each_step_needs():
    steps = {config.name: plans._step(config, NIGHT, "the mark") for config in plans.pipelines_of("night")}
    scores, snapshots, log = (steps[name] for name in ("daily_matchup_scores", "lineup_snapshots", "player_game_stats"))
    assert scores.not_before == snapshots.not_before == datetime(2026, 3, 5, 8, tzinfo=timezone.utc)     # 3 AM Eastern
    assert snapshots.after == ["daily_matchup_scores"] and snapshots.without_them_at is None
    assert {name for name, step in steps.items() if step.mark} == {"player_game_stats", "game_schedule"}
    assert (log.after, log.not_before, log.tries, log.retry_minutes) == ([], None, None, None)

    day = date(2026, 3, 5)
    steps = {config.name: plans._step(config, day) for config in plans.pipelines_of("morning")}
    assert steps["daily_rankings"].after == ["live_projection"]
    assert steps["daily_rankings"].without_them_at == datetime(2026, 3, 5, 15, 30, tzinfo=timezone.utc)  # 10:30 AM
    assert (steps["analyst"].tries, steps["analyst"].retry_minutes) == (3, 60)


@pytest.mark.parametrize("outcome", ["failed", "busy"])
def test_a_failure_has_no_time_of_its_own(outcome):
    """When to try again is the flow's to say. A time stands only where a source has one."""
    with pytest.raises(ValidationError, match="is the flow's to say"):
        RunAnswer(outcome=outcome, said="no", until=SOON)
    assert RunAnswer(outcome="done", said="stored, and more is expected", until=SOON).until == SOON


@pytest.fixture
def ran(monkeypatch):
    """What `run` starts, and what its pipelines come to."""
    state = {"asked": [], "result": {"status": ApiStatus.SUCCESS, "records_processed": 3}, "moved": False, "tune": None}

    async def run_pipeline(name, **how):
        state["asked"].append((name, how))
        return PipelineResult(message="as it went", started_at="", **state["result"])

    async def in_a_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(plans, "run_pipeline", run_pipeline)
    monkeypatch.setattr(plans, "run_in_db_thread", in_a_thread)
    monkeypatch.setattr(plans, "close_cut_runs", lambda: 0)
    monkeypatch.setattr(schedule_change, "read", lambda mark, now: schedule_change.Reading(state["moved"], "new"))
    monkeypatch.setattr(flow_timers, "on_the_schedule", lambda now: [NEXT_TURN])
    monkeypatch.setattr(model_tuning, "next_run", lambda since=None: state["tune"])
    monkeypatch.setattr(model_tuning, "went_live", lambda since: "live" in state and state["live"] >= since)
    monkeypatch.setattr(nights, "first_start", lambda day: state.get("first"))
    today = datetime.now(plans.EASTERN).date()
    state["run"] = lambda name, plan="night", day=today, mark=None: asyncio.run(
        plans.run(plan, day, RunPipeline(pipeline=name, mark=mark)))
    return state


@pytest.mark.parametrize("result, outcome, until", [
    ({"status": ApiStatus.SUCCESS}, "done", None),
    ({"status": ApiStatus.SUCCESS, "until": SOON}, "done", SOON),
    ({"status": ApiStatus.ERROR, "waiting": True, "until": SOON}, "not_ready", SOON),
    ({"status": ApiStatus.ERROR, "waiting": True}, "not_ready", None),
    ({"status": ApiStatus.ERROR, "error": "no"}, "failed", None),
    ({"status": ApiStatus.SKIPPED}, "busy", None),
])
def test_a_run_goes_one_of_four_ways(ran, result, outcome, until):
    ran["result"] = result
    answer = ran["run"]("team_stats")
    assert (answer.outcome, answer.until, answer.said) == (outcome, until, "as it went")


def test_a_nights_run_is_for_the_night_and_a_mornings_goes_by_the_day(ran):
    ran["run"]("player_game_stats", day=NIGHT)
    ran["run"]("live_projection", plan="morning")
    assert ran["asked"] == [("player_game_stats", {"nba_date": NIGHT, "options": {"unasked": True}}),
                            ("live_projection", {"nba_date": None, "options": {"unasked": True}})]


def test_a_backfill_of_an_old_night_goes_by_its_date_and_never_by_how_things_stand_now(ran):
    ran["run"]("player_game_stats", plan="backfill", day=NIGHT)
    assert ran["run"]("team_stats", plan="backfill", day=NIGHT).outcome == "failed"
    assert ran["asked"] == [("player_game_stats", {"date_override": NIGHT})]


def test_a_backfill_before_the_next_games_writes_over_what_is_stored_and_reads_what_stands_now_as_the_night_does(ran):
    """A stored lineup is only written again for a `date_override`, and the season's totals wait for the game log only without."""
    last_night = datetime.now(plans.EASTERN).date() - timedelta(days=1)
    ran["run"]("lineup_snapshots", plan="backfill", day=last_night)
    ran["run"]("team_stats", plan="backfill", day=last_night)
    assert ran["asked"] == [("lineup_snapshots", {"date_override": last_night}),
                            ("team_stats", {"nba_date": last_night, "options": {"unasked": True}})]


def test_a_backfill_has_the_engine_read_the_night_again(ran):
    """An older night's leaves out the season's totals, which is where a night's own has it told."""
    assert ran["run"]("player_game_stats", plan="backfill", day=NIGHT).reprice
    assert not ran["run"]("game_plays", plan="backfill", day=NIGHT).reprice
    assert not ran["run"]("player_game_stats", day=NIGHT).reprice
    ran["result"] = {"status": ApiStatus.ERROR, "error": "no"}
    assert not ran["run"]("player_game_stats", plan="backfill", day=NIGHT).reprice


def test_the_engine_is_poked_for_what_it_reads_once_it_is_stored(ran):
    assert ran["run"]("player_season_stats").reprice
    assert not ran["run"]("team_stats").reprice
    ran["result"] = {"status": ApiStatus.ERROR, "error": "no"}
    assert not ran["run"]("player_season_stats").reprice
    ran["result"] = {"status": ApiStatus.ERROR, "error": "the last reads failed", "records_processed": 500}
    assert ran["run"]("analyst", plan="morning").reprice     # its projection was stored before it failed


def test_a_moved_game_is_passed_on_by_a_run_that_stored_something(ran):
    ran["moved"] = True
    answer = ran["run"]("game_schedule", mark="2026-03-04 abc")
    assert answer.reprice and answer.timed == [NEXT_TURN] and answer.came_in == schedule_change.TOLD
    answer = ran["run"]("game_schedule")
    assert (answer.reprice, answer.timed, answer.came_in) == (False, [], None)
    ran["result"] = {"status": ApiStatus.ERROR, "error": "no", "records_processed": 4}
    assert ran["run"]("game_schedule", mark="2026-03-04 abc").reprice
    ran["result"] = {"status": ApiStatus.ERROR, "error": "no"}      # what the other of the two moved, it has passed on
    assert not ran["run"]("game_schedule", mark="2026-03-04 abc").reprice


def test_the_scores_call_for_the_tuning_that_is_due(ran):
    assert ran["run"]("model_score", plan="morning").then == []
    ran["tune"] = "model_refit"
    [step] = ran["run"]("model_score", plan="morning").then
    assert (step.pipeline, step.after, step.tries) == ("model_refit", [], 1)
    assert not ran["run"]("model_refit", plan="morning").reprice
    # Put in force by a run whose answer was lost: the next one says so
    ran["live"] = plans.at_et(datetime.now(plans.EASTERN).date(), plan_times.MORNING_STARTS_ET) + timedelta(seconds=1)
    assert ran["run"]("model_trial", plan="morning").reprice
    ran["result"] = {"status": ApiStatus.ERROR, "error": "no"}
    assert ran["run"]("model_score", plan="morning").then == []


def test_what_can_only_be_read_now_isnt_stored_under_an_old_night(ran):
    only_now = {name for name, cls in PIPELINE_REGISTRY.items() if cls.config.only_now}
    assert only_now == {"daily_matchup_scores", "player_ownership", "player_season_stats", "player_advanced_stats", "team_stats"}
    today = datetime.now(plans.EASTERN).date()
    for name in only_now:
        assert ran["run"](name, day=today - timedelta(days=2)).outcome == "failed"
    assert ran["asked"] == []
    last_night = today - timedelta(days=1)
    assert ran["run"]("player_ownership", day=last_night).outcome == "done"
    ran["first"] = datetime.now(timezone.utc) + timedelta(minutes=1)
    assert ran["run"]("team_stats", day=last_night).outcome == "done"
    ran["first"] = datetime.now(timezone.utc) - timedelta(minutes=1)     # tonight's games are in the totals from here on
    assert ran["run"]("team_stats", day=last_night).outcome == "failed"
    assert ran["run"]("player_game_stats", day=last_night).outcome == "done"


def test_a_pipeline_this_build_doesnt_have_is_a_failure(ran):
    assert ran["run"]("gone").outcome == "failed" and ran["asked"] == []
