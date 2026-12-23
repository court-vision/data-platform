"""
A game night as the flows service runs it (services/night_flow.py), against Postgres: each look runs one
pipeline or says when one may run, and the looks that follow from the answers take the night from its last
final to closed. `Flow` stands in for the Night object: it keeps the memory, and takes each look at the time
the answer before it named.
"""

import asyncio
from datetime import date, datetime, time, timedelta, timezone

import pytest
from freezegun import freeze_time

from db.base import db
from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import DISPATCHED, WINDOW_CLOSED, PipelineBatch
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines import get_pipelines_by_category
from pipelines.config import PipelineCategory
from pipelines.extractors.nba_api import NBAApiExtractor
from pipelines.gates import GateDecision
from schemas.common import ApiStatus
from schemas.flows import Look, NightMemory
from schemas.pipeline import PipelineResult
from services import espn_watermark, night_flow, post_game

pytestmark = pytest.mark.integration

NIGHT = date(2026, 3, 4)            # its last tip is at 22:00 ET: the window is 00:30 to 04:30 ET on the 5th
NAMES = [cls.config.name for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)]
BY_2_AM_CST = {"daily_matchup_scores", "lineup_snapshots", "move_ledger", "game_plays"}


def et(hour: int, minute: int = 0, day: int = 5) -> datetime:
    """Eastern standard time on that day of March 2026, as UTC."""
    return datetime(2026, 3, day, hour, minute, tzinfo=timezone.utc) + timedelta(hours=5)


class Flow:
    """The Night object, and what its looks are answered with."""

    def __init__(self, state):
        self.state, self.memory, self.looks = state, NightMemory(), []

    def look(self, at: datetime):
        with freeze_time(at):
            answer = asyncio.run(night_flow.look(NIGHT, Look(night=self.memory)))
        self.looks.append((at, answer))
        return answer

    def run(self, at: datetime, until: datetime | None = None):
        """Looks from `at` until the night is closed, or its next look is past `until`."""
        for _ in range(80):
            answer = self.look(at)
            self.memory = answer.night
            if answer.due_at is None or (until is not None and answer.due_at > until):
                return answer
            at = max(answer.due_at, at + timedelta(seconds=30))    # each look takes a while
        raise AssertionError("the night never closed")

    def told(self) -> list:
        return [(at, answer) for at, answer in self.looks if answer.reprice or answer.timed]


@pytest.fixture
def night(integration_db, teams, monkeypatch):
    for model in (PipelineBatch, PipelineRun, Game):
        model.delete().execute()
    for game_id, day, tip in (("0022500901", NIGHT, time(19, 0)), ("0022500902", NIGHT, time(22, 0)),
                              ("0022500910", date(2026, 3, 6), time(19, 0))):
        Game.create(game_id=game_id, game_date=day, season="2025-26", home_team="BOS", away_team="NYK",
                    status="scheduled", start_time_et=tip)
    state = {"ran": [], "fail": set(), "locked": set(), "final": True, "asked": 0, "alerts": [], "stores": {}}

    async def run_pipeline(name, nba_date=None):
        assert nba_date == NIGHT
        state["ran"].append((name, datetime.now(timezone.utc)))
        state["stores"].get(name, lambda: None)()
        if name in state["locked"]:
            return PipelineResult(status=ApiStatus.SKIPPED, message="locked", started_at="")
        with db.connection_context():
            run = PipelineRun.start_run(name)
            if name in state["fail"]:
                run.mark_failed("no")
                return PipelineResult(status=ApiStatus.ERROR, message="no", started_at="", error="no")
            run.mark_success(3)
        return PipelineResult(status=ApiStatus.SUCCESS, message="ok", started_at="", records_processed=3)

    def espn(nba_date, observed=None, succeeded_tonight=False, attempts_tonight=0):
        """ESPN's batch lands at 2:20 AM CST."""
        if datetime.now(timezone.utc) < et(3, 20):
            return GateDecision(False, "period_unchanged", {"espn_period": 54})
        if succeeded_tonight:
            return GateDecision(False, "period_unchanged_already_ran", {"espn_period": 55})
        return GateDecision(True, "period_advanced", {"espn_period": 55})

    def check_final(self, day):
        state["asked"] += 1
        if isinstance(state["final"], Exception):
            raise state["final"]
        return state["final"]

    class Alerts:
        async def notify_async(self, event):
            state["alerts"].append(event)

    monkeypatch.setattr(night_flow, "run_pipeline", run_pipeline)
    monkeypatch.setattr(night_flow, "probe_espn_watermark", lambda: None)
    monkeypatch.setattr(night_flow, "get_alert_service", Alerts)
    monkeypatch.setattr(espn_watermark, "scoring_period_advanced", espn)
    monkeypatch.setattr(post_game, "night_period", lambda day: 54)
    monkeypatch.setattr(NBAApiExtractor, "check_all_games_final", check_final)
    yield Flow(state)
    for model in (PipelineBatch, PipelineRun, Game):
        model.delete().execute()


def _rows():
    return list(PipelineBatch.select().order_by(PipelineBatch.triggered_at))


def test_a_night_from_its_last_final_to_closed(night):
    night.memory = NightMemory(final=True)     # what the clock's last state said
    closed = night.run(et(0, 40))

    assert closed.did == "closed: every pipeline ran"
    ran = [name for name, _ in night.state["ran"]]
    assert sorted(ran) == sorted(NAMES)              # each once
    early = [name for name in ran if name not in BY_2_AM_CST]
    assert ran[:len(early)] == early                 # what waits for the small hours comes after the rest
    at = dict(night.state["ran"])
    assert all(at[name] >= et(3) for name in BY_2_AM_CST)
    assert at["daily_matchup_scores"] >= et(3, 20) and at["lineup_snapshots"] >= at["daily_matchup_scores"]
    assert night.state["asked"] == 0                 # the scoreboard isn't asked: live stats has said so

    # What reads the game log is told once, by the look that stored the last of it
    [(told_at, told)] = night.told()
    assert told.did == "player_season_stats: success" and told.reprice
    assert [(t.object, t.key, t.due_at) for t in told.timed] == [("Morning", "2026-03-05", et(3, 15))]

    batches = [row for row in _rows() if row.decision == DISPATCHED]
    assert all(row.completed_at is not None for row in batches)
    outcomes = {name: row.pipelines[name]["status"] for row in batches for name in row.pipelines
                if row.pipelines[name].get("status")}
    assert outcomes == dict.fromkeys(NAMES, "success")
    [close] = [row for row in _rows() if row.decision == WINDOW_CLOSED]
    assert (close.reason, close.alerted) == ("complete", False)
    assert night.state["alerts"] == []


def test_a_failed_pipeline_is_tried_again_in_15_minutes_and_holds_only_what_needs_it(night):
    night.state["fail"] = {"player_game_stats"}
    _begun(night)
    waits = night.run(et(0, 40), until=et(0, 50))
    ran = [name for name, _ in night.state["ran"]]
    assert ran == ["player_game_stats", "player_ownership", "player_advanced_stats", "game_schedule"]
    assert waits.due_at == et(0, 40) + timedelta(minutes=15)
    assert night.told() == []

    night.state["fail"] = set()
    night.run(waits.due_at, until=et(1, 30))
    assert [name for name, _ in night.state["ran"]][4:] == [
        "player_game_stats", "player_season_stats", "player_rolling_stats", "team_stats"]
    assert len(night.told()) == 1


def _begun(night):
    """A night whose games are over and that has noted the schedule, its first look."""
    night.memory = NightMemory(final=True)
    noted = night.look(et(0, 39))
    assert noted.did == "noted the schedule" and noted.due_at == et(0, 39) and night.state["ran"] == []
    night.memory = noted.night


def test_a_look_taken_again_does_what_is_left(night):
    """The answer to a look was lost: the object asks again with the memory it had."""
    _begun(night)
    first = night.look(et(0, 40))
    assert first.did == "player_game_stats: success"
    again = night.look(et(0, 41))                    # night.memory is still the one before the first look
    assert again.did == "player_ownership: success"
    assert [name for name, _ in night.state["ran"]] == ["player_game_stats", "player_ownership"]


def test_the_box_scores_are_told_of_even_when_the_look_that_stored_them_is_lost(night):
    _begun(night)
    night.memory = night.look(et(0, 40)).night       # player_game_stats
    night.memory = night.look(et(0, 41)).night       # player_ownership
    assert night.look(et(0, 42)).reprice             # player_season_stats, whose answer never arrives
    assert night.look(et(0, 43)).reprice             # so the next look says it


def test_a_pipeline_another_run_holds_is_left_a_moment(night):
    _begun(night)
    night.state["locked"] = {"player_game_stats"}
    answer = night.look(et(0, 40))
    assert answer.did == "player_game_stats: skipped"
    assert answer.due_at == et(0, 42)


def test_a_night_live_stats_never_called_final_asks_the_scoreboard(night):
    before = night.look(et(23, 0, day=4))
    assert before.did == "the games can't be over yet" and before.due_at == et(1, 30)
    assert night.state["asked"] == 0

    night.state["final"] = False
    assert night.look(et(1, 30)).due_at == et(1, 45)
    night.state["final"] = RuntimeError("scoreboard down")
    assert night.look(et(1, 45)).due_at == et(2)
    assert night.state["ran"] == [] and not night.look(et(1, 45)).night.final

    night.state["final"] = True
    answer = night.look(et(2))
    assert answer.did == "noted the schedule" and answer.due_at == et(2) and answer.night.final


def test_a_window_that_closes_on_a_pipeline_that_never_ran_says_so_once(night):
    night.memory = NightMemory(final=True)
    night.state["fail"] = {"team_stats"}
    closed = night.run(et(0, 40))
    assert closed.did == "closed: its window has closed; never ran: team_stats"
    assert night.looks[-1][0] == et(4, 31)
    [alert] = night.state["alerts"]
    assert alert.severity == "critical" and alert.fields["missing"] == "team_stats"
    [close] = [row for row in _rows() if row.decision == WINDOW_CLOSED]
    assert (close.reason, close.alerted) == ("incomplete", True)

    ran = len(night.state["ran"])
    assert night.look(et(5)).did == "closed: the night is closed already"
    assert len(night.state["ran"]) == ran and len(night.state["alerts"]) == 1


def test_a_late_look_counts_only_the_nights_own_runs(night):
    """Asked days late, when the next game night has run: its runs are not this night's."""
    for name in NAMES:
        PipelineRun.create(pipeline_name=name, started_at=et(1, day=7), status="success")
    night.memory = NightMemory(final=True)
    assert night.look(et(7, day=7)).did == f"closed: its window has closed; never ran: {', '.join(sorted(NAMES))}"
    assert night.state["ran"] == [] and len(night.state["alerts"]) == 1


def test_an_early_last_tip_still_leaves_the_night_its_snapshot(night):
    """The last tip of 2026-11-16 was at 9 PM ET. Counted from it, the window closed at 2 AM CST, the minute the
    matchup scores may first run: the next day's snapshot was never written, and the live scores read 0."""
    Game.update(start_time_et=time(21, 0)).where(Game.game_id == "0022500902").execute()
    night.memory = NightMemory(final=True)
    assert night.run(et(23, 45, day=4)).did == "closed: every pipeline ran"
    assert dict(night.state["ran"])["daily_matchup_scores"] >= et(3, 20)


def test_a_day_without_games_has_no_night(night):
    Game.delete().where(Game.game_date == NIGHT).execute()
    answer = night.look(et(3))
    assert answer.due_at is None and answer.did == "closed: no games that night"
    assert _rows() == []


def test_a_game_that_a_pipeline_moved_is_passed_on_once_by_the_look_that_ran_it(night, teams):
    teams.dime(5)
    teams.add(9, account={"daily_actions_level": "act"})
    night.memory = NightMemory(final=True)
    night.state["stores"]["game_schedule"] = lambda: Game.update(game_date=date(2026, 3, 5)).where(
        Game.game_id == "0022500910").execute()               # the next game, a day earlier
    night.run(et(0, 40), until=et(1, 30))
    [told] = [answer for _, answer in night.told() if answer.did.startswith("game_schedule")]
    assert told.reprice
    timed = {(t.object, t.key): t.due_at for t in told.timed}
    assert timed["Calendar", "pre-game"] == et(16, 30) and timed["Calendar", "day-turn"] == et(3, 5)
    assert set(timed) == {("Calendar", "pre-game"), ("Calendar", "day-turn"), ("Team", "5")}
    assert len(night.told()) == 2                              # that, and the box scores
    assert night.memory.schedule == told.night.schedule


def test_a_moved_game_is_passed_on_even_when_the_look_that_moved_it_is_lost(night, teams):
    teams.dime(5)
    _begun(night)
    night.state["stores"]["player_game_stats"] = lambda: Game.update(start_time_et=time(18)).where(
        Game.game_id == "0022500910").execute()
    assert night.look(et(0, 40)).reprice             # its answer never arrives, so the memory is what it was
    again = night.look(et(0, 41))
    assert again.did == "player_ownership: success" and again.reprice and "Team" in {t.object for t in again.timed}


def test_what_a_lost_answer_had_to_tell_is_told_by_the_look_that_closes_the_night_and_after(night, teams):
    teams.dime(5)
    night.memory = NightMemory(final=True)
    night.state["fail"] = {"team_stats"}             # so the night is open until its window closes
    waits = night.run(et(0, 40), until=et(4, 20))
    assert waits.night.game_logs
    Game.update(start_time_et=time(18)).where(Game.game_id == "0022500910").execute()    # by a run no answer came of
    closed = night.look(et(4, 31))
    assert closed.did.startswith("closed: its window has closed") and closed.due_at is None
    after = night.look(et(4, 32))                    # and that one is lost too
    assert after.did == "closed: the night is closed already"
    for answer in (closed, after):
        assert answer.reprice and {t.object for t in answer.timed} == {"Calendar", "Team"}
    night.memory = after.night
    assert not night.look(et(4, 33)).reprice


def test_a_night_another_road_closed_has_nothing_to_tell(night):
    PipelineBatch.open("post_game", NIGHT, WINDOW_CLOSED, "complete")
    night.memory = NightMemory(final=True)
    answer = night.look(et(5))
    assert (answer.did, answer.reprice, answer.timed) == ("closed: the night is closed already", False, [])


def test_the_box_scores_and_a_moved_game_found_by_one_look_are_both_told(night, teams):
    teams.dime(5)
    night.memory = NightMemory(final=True)
    night.state["stores"]["player_season_stats"] = lambda: Game.update(start_time_et=time(18)).where(
        Game.game_id == "0022500910").execute()
    night.run(et(0, 40), until=et(1, 30))
    [(_, told)] = night.told()
    assert told.night.game_logs and {t.object for t in told.timed} == {"Morning", "Calendar", "Team"}
