"""
POST /v1/internal/pipelines/live-stats once the night is over.

gofer fires live-stats until 4 AM ET, every 5 s while a game is on and
every 15 s after an answer that says none is (`quiet`). Until 2026-10 every one of those polls ran the pipeline after the last
final: it fetched every box score again and rewrote every row, 531 runs on
2026-10-12 alone and half of all DB execution time in prod. When every game of
the date has its final box score stored (`stored_final_games`, tested against
Postgres in tests/integration/test_live_stats_settled.py), the endpoint now
answers what the scoreboard check would have said, all games complete, without
running anything. While any row of the date is still live the night cannot be
over, so that cheaper read (`live_rows_open`) is all the endpoint asks then.

"Every game of the date" is every game the scoreboard listed on a poll (each
run snapshots each) and every game of the slate the endpoint gated on
(nba.games, or the scoreboard when the schedule has none), so a game no run
has seen yet keeps the night open.

The database and the NBA are faked at the model and extractor boundary: these
are contract tests for the endpoint's decisions.
"""

from __future__ import annotations

import os
from datetime import date, datetime, time, timezone

import pytest
from fastapi import FastAPI
from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient
from freezegun import freeze_time

from api.v1 import pipelines as pipelines_api
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.live_player_stats import LivePlayerStats
from pipelines import live_game_stats
from pipelines.extractors.nba_api import NBAApiExtractor
from pipelines.live_game_stats import LiveGameStatsPipeline, StoredFinalGames
from schemas.common import ApiStatus
from schemas.flows import NightState
from schemas.pipeline import PipelineResult

PATH = "/v1/internal/pipelines/live-stats"
GAME_DATE = date(2026, 3, 4)
DURING_GAMES = "2026-03-05T01:00:00Z"  # 20:00 ET; first tip 19:00 ET
BEFORE_TIP = "2026-03-04T22:00:00Z"    # 17:00 ET

SHEET = {
    "game_date": "2026-03-04",
    "written_at": "2026-03-05T01:00:01.250000",
    "games": [{
        "game_id": "g1", "home_team": "SAS", "away_team": "DAL", "home_score": 31,
        "away_score": 28, "period": 2, "game_clock": "PT07M12.00S", "game_status": 2,
        "captured_at": "2026-03-05T01:00:01.250000",
    }],
    "lines": [{
        "player_id": 1641705, "espn_id": 5104157, "player_name": "Victor Wembanyama",
        "game_id": "g1", "game_date": "2026-03-04", "game_status": 2, "period": 2,
        "game_clock": "PT07M12.00S", "fpts": 24, "pts": 12, "reb": 6, "ast": 1, "stl": 0,
        "blk": 3, "tov": 1, "min": 14, "fgm": 5, "fga": 8, "fg3m": 1, "fg3a": 3, "ftm": 1,
        "fta": 2, "last_updated": "2026-03-05T01:00:01.100000",
    }],
}

ALL_STORED = StoredFinalGames(frozenset({"g1", "g2"}), frozenset({"g1", "g2"}), False)
ONE_STILL_ON = StoredFinalGames(frozenset({"g1", "g2"}), frozenset({"g1"}), False)


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(pipelines_api.router, prefix="/v1/internal")
    # Build the routes' dependants before freeze_time swaps `date` for FakeDate.
    list(iter_route_contexts(app.routes))
    return TestClient(app)


@pytest.fixture
def night(monkeypatch):
    """Two games tonight, first tip 19:00 ET. Returns what the endpoint did."""
    did = {
        "live_row_reads": [], "stored_reads": [], "runs": [],
        "scoreboard": 0, "finalize_by_time": 0, "finalize_all": 0,
    }
    state = {
        "live_rows": False, "stored": ONE_STILL_ON, "scoreboard_final": False,
        # The slate: nba.games for the date, and the scoreboard when that is empty.
        "schedule": ["g1", "g2"], "scoreboard_games": [],
    }

    async def same_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(pipelines_api, "run_in_db_thread", same_thread)
    monkeypatch.setattr(
        Game,
        "get_games_on_date",
        classmethod(lambda cls, d: [Game(game_id=game_id) for game_id in state["schedule"]]),
    )
    monkeypatch.setattr(Game, "get_earliest_game_time_on_date", classmethod(lambda cls, d: time(19, 0)))

    def live_rows(game_date):
        did["live_row_reads"].append(game_date)
        return state["live_rows"]

    def stored(game_date, settle_minutes=None):
        did["stored_reads"].append(game_date)
        return state["stored"]

    monkeypatch.setattr(live_game_stats, "live_rows_open", live_rows)
    monkeypatch.setattr(live_game_stats, "stored_final_games", stored)

    async def run(self, date_override=None, options=None, nba_date=None):
        did["runs"].append(nba_date)
        return PipelineResult(
            status=ApiStatus.SUCCESS, message="live_game_stats completed successfully",
            started_at="2026-03-05T01:00:00", records_processed=40, duration_seconds=8.5,
        )

    monkeypatch.setattr(LiveGameStatsPipeline, "run", run)

    def scoreboard(self, game_date):
        did["scoreboard"] += 1
        return state["scoreboard_final"]

    monkeypatch.setattr(NBAApiExtractor, "check_all_games_final", scoreboard)
    monkeypatch.setattr(
        NBAApiExtractor, "get_scoreboard_games", lambda self, game_date: state["scoreboard_games"]
    )

    def by_time(cls, game_date, stale_minutes=30):
        did["finalize_by_time"] += 1
        return 0

    def all_final(cls, game_date):
        did["finalize_all"] += 1
        return 0

    monkeypatch.setattr(LivePlayerStats, "finalize_stale_by_time", classmethod(by_time))
    monkeypatch.setattr(LivePlayerStats, "finalize_stale_games", classmethod(all_final))

    # The sheet the answer carries for the live wire, read back after the run.
    did["sheet_reads"] = []
    state["sheet"] = SHEET

    def sheet(game_date, slate=()):
        # What had happened by the time it was read.
        did["sheet_reads"].append(
            (game_date, sorted(slate), len(did["runs"]), did["finalize_by_time"], did["finalize_all"])
        )
        if isinstance(state["sheet"], Exception):
            raise state["sheet"]
        return state["sheet"]

    monkeypatch.setattr(pipelines_api, "live_sheet", sheet)

    # Whose plays are to be read next, worked out from the sheet's games.
    state["plays_due"] = []

    def plays_due(games):
        if isinstance(state["plays_due"], Exception):
            raise state["plays_due"]
        return [game.game_id for game in games if game.game_id in state["plays_due"]]

    monkeypatch.setattr(pipelines_api, "plays_due", plays_due)

    # Where the night stands, for the flow that runs it (services/night_state.py).
    state["lines_at"] = None

    def night_state(game_date, final):
        if isinstance(state["lines_at"], Exception):
            raise state["lines_at"]
        return NightState(night=game_date, final=final, lines_at=state["lines_at"])

    monkeypatch.setattr(pipelines_api, "night_state", night_state)
    did["state"] = state
    return did


def _post(client):
    token = os.environ.get("PIPELINE_API_TOKEN", "test-token")
    res = client.post(PATH, headers={"Authorization": f"Bearer {token}"})
    assert res.status_code == 200, res.text
    return res.json()


@pytest.mark.api
def test_a_night_whose_games_are_all_stored_final_is_done_without_a_run(client, night):
    night["state"]["stored"] = ALL_STORED

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert body["status"] == "success"
    assert body["message"] == f"All 2 games final and stored for {GAME_DATE}"
    data = body["data"]
    assert data["all_games_complete"] is True
    assert data["status"] == "skipped" and data["records_processed"] == 0
    assert data["games_total"] == 2

    assert night["live_row_reads"] == night["stored_reads"] == [GAME_DATE]
    assert night["runs"] == []
    assert night["scoreboard"] == 0
    assert night["finalize_by_time"] == night["finalize_all"] == 0


@pytest.mark.api
def test_a_scheduled_game_no_run_has_seen_keeps_the_night_open(client, night):
    """g3 is on tonight's schedule but in no snapshot: the night is not over.

    Every game the store knows is settled, so the store alone says complete.
    Answering that would skip the run that would list g3, and so would every
    later poll: g3 would never be read.
    """
    night["state"]["schedule"] = ["g1", "g2", "g3"]
    night["state"]["stored"] = ALL_STORED

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["runs"] == [GAME_DATE]
    assert night["scoreboard"] == 1
    data = body["data"]
    assert data["all_games_complete"] is False
    assert data["games_total"] == 3


@pytest.mark.api
def test_a_scoreboard_game_no_run_has_seen_keeps_the_night_open(client, night):
    """No games in nba.games: the scoreboard read for the gate is the slate."""
    night["state"]["schedule"] = []
    night["state"]["scoreboard_games"] = [
        {"game_id": game_id, "game_status": 3} for game_id in ("g1", "g2", "g3")
    ]
    night["state"]["stored"] = ALL_STORED

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["runs"] == [GAME_DATE]
    assert body["data"]["games_total"] == 3


@pytest.mark.api
def test_the_count_reported_is_every_game_named_as_stored(client, night):
    """g3 was on the scoreboard but is not in nba.games: it is still one of the night's games."""
    night["state"]["stored"] = StoredFinalGames(
        frozenset({"g1", "g2", "g3"}), frozenset({"g1", "g2", "g3"}), False
    )

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["runs"] == []
    assert body["message"] == f"All 3 games final and stored for {GAME_DATE}"
    assert body["data"]["games_total"] == 3
    assert body["data"]["all_games_complete"] is True


@pytest.mark.api
def test_a_game_still_to_settle_runs_the_pipeline_and_asks_the_scoreboard(client, night):
    night["state"]["stored"] = ONE_STILL_ON

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["runs"] == [GAME_DATE]
    assert night["scoreboard"] == 1
    assert night["finalize_by_time"] == 1
    assert night["finalize_all"] == 0
    assert body["data"]["status"] == "success" and body["data"]["records_processed"] == 40
    assert body["data"]["all_games_complete"] is False


@pytest.mark.api
def test_while_a_row_is_live_the_stored_finals_are_not_read(client, night):
    """Games on: the night cannot be over, and one small read says so.

    The stored-final query costs about 11 ms in prod (it reads every snapshot
    of the night); it used to run on every poll of the night here, and again
    in the pipeline.
    """
    night["state"]["live_rows"] = True
    night["state"]["stored"] = ALL_STORED  # never consulted

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["live_row_reads"] == [GAME_DATE]
    assert night["stored_reads"] == []
    assert night["runs"] == [GAME_DATE]
    assert night["scoreboard"] == 1
    assert body["data"]["all_games_complete"] is False


@pytest.mark.api
def test_the_scoreboard_still_ends_a_night_the_store_has_not_caught_up_with(client, night):
    """Final on the scoreboard but inside the settle margin: the old path, unchanged."""
    night["state"]["stored"] = ONE_STILL_ON
    night["state"]["scoreboard_final"] = True

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["runs"] == [GAME_DATE]
    assert night["finalize_all"] == 1
    assert body["data"]["all_games_complete"] is True


@pytest.mark.api
def test_a_store_that_cannot_be_read_falls_back_to_the_full_run(client, night, monkeypatch):
    def broken(game_date, settle_minutes=None):
        raise RuntimeError("relation nba.live_game_score_snapshots does not exist")

    monkeypatch.setattr(live_game_stats, "stored_final_games", broken)
    night["state"]["scoreboard_final"] = True

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["runs"] == [GAME_DATE]
    assert night["scoreboard"] == 1
    assert body["data"]["all_games_complete"] is True


@pytest.mark.api
@pytest.mark.parametrize("due,sheet,said", [
    (["g1", "g9"], SHEET, ["g1"]),
    ([], SHEET, None),
    (RuntimeError("relation nba.game_play_feeds does not exist"), SHEET, None),
    (["g1"], RuntimeError("no sheet"), None),
], ids=["in-play", "none-due", "cannot-be-read", "no-sheet"])
def test_a_run_names_the_games_whose_plays_are_due(client, night, due, sheet, said):
    night["state"]["plays_due"], night["state"]["sheet"] = due, sheet

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert body["status"] == "success"
    assert body["data"]["plays_due"] == said


@pytest.mark.api
def test_before_tip_off_the_live_tables_are_not_read(client, night):
    with freeze_time(BEFORE_TIP):
        body = _post(client)

    assert body["data"]["all_games_complete"] is False
    assert night["live_row_reads"] == night["stored_reads"] == []
    assert night["runs"] == []


@pytest.mark.unit
@pytest.mark.parametrize(
    ("stored", "complete"),
    [
        (StoredFinalGames(frozenset(), frozenset(), False), False),  # no run yet tonight
        (ONE_STILL_ON, False),
        (ALL_STORED, True),
        # Every game settled, but some row of the date is still live.
        (StoredFinalGames(frozenset({"g1"}), frozenset({"g1"}), True), False),
    ],
)
def test_complete_means_every_listed_game_settled_and_no_live_row(stored, complete):
    assert stored.complete is complete


@pytest.mark.api
def test_a_run_answers_with_the_night_it_left_for_the_live_wire(client, night):
    """gofer hands the sheet to the live wire: it is read after the run and
    the finalize steps, for the slate gated on, and carried whole."""
    night["state"]["stored"] = ONE_STILL_ON

    with freeze_time(DURING_GAMES):
        body = _post(client)

    # One read, of tonight's slate, after the run and the time-based finalize.
    assert night["sheet_reads"] == [(GAME_DATE, ["g1", "g2"], 1, 1, 0)]
    assert body["data"]["sheet"] == SHEET


@pytest.mark.api
def test_the_sheet_is_read_after_the_full_finalize_too(client, night):
    night["state"]["scoreboard_final"] = True

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["sheet_reads"] == [(GAME_DATE, ["g1", "g2"], 1, 1, 1)]
    assert body["data"]["sheet"]["lines"][0]["player_name"] == "Victor Wembanyama"


@pytest.mark.api
def test_a_skip_carries_no_sheet(client, night):
    """No run, nothing new for the screens: the wire keeps what it has."""
    night["state"]["stored"] = ALL_STORED
    with freeze_time(DURING_GAMES):
        done = _post(client)
    with freeze_time(BEFORE_TIP):
        early = _post(client)

    assert night["sheet_reads"] == []
    assert done["data"]["sheet"] is None
    assert early["data"]["sheet"] is None


@pytest.mark.api
def test_a_sheet_that_does_not_hold_together_leaves_the_answer_as_it_was(client, night):
    """A row that fails the sheet's shape costs the wire this run's sheet, not
    gofer the run's answer."""
    bad = {**SHEET, "lines": [{**SHEET["lines"][0], "fpts": "not a number"}]}
    night["state"]["sheet"] = bad

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert body["status"] == "success"
    assert body["data"]["quiet"] is False
    assert body["data"]["sheet"] is None


@pytest.mark.api
def test_a_sheet_that_cannot_be_read_leaves_the_answer_as_it_was(client, night):
    night["state"]["sheet"] = RuntimeError("connection reset")

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["runs"] == [GAME_DATE]
    assert body["status"] == "success"
    assert body["data"]["records_processed"] == 40
    assert body["data"]["sheet"] is None


# ── the night is over: what the clock's state of it starts the night's flow on ──


def _settles_during_the_run(night):
    """Before the run one game is still to settle; the run (and the minutes) settle it."""
    reads = iter([ONE_STILL_ON, ALL_STORED])
    night["state"]["stored"] = None

    def stored(game_date, settle_minutes=None):
        night["stored_reads"].append(game_date)
        return next(reads)

    return stored


@pytest.mark.api
def test_the_run_that_completes_the_night_says_so_and_so_does_every_answer_after_it(client, night, monkeypatch):
    monkeypatch.setattr(live_game_stats, "stored_final_games", _settles_during_the_run(night))

    with freeze_time(DURING_GAMES):
        said = [_post(client)["data"]["night"]["final"]]
        # The next poll finds the night complete before any run.
        night["state"]["stored"] = ALL_STORED
        monkeypatch.setattr(live_game_stats, "stored_final_games", lambda game_date, settle_minutes=None: ALL_STORED)
        said.append(_post(client)["data"]["night"]["final"])

    assert night["runs"] == [GAME_DATE] and said == [True, True]


@pytest.mark.api
def test_a_run_that_leaves_a_game_to_settle_doesnt_end_the_night(client, night):
    night["state"]["stored"] = ONE_STILL_ON

    with freeze_time(DURING_GAMES):
        said = _post(client)["data"]["night"]

    assert night["runs"] == [GAME_DATE] and said["final"] is False


@pytest.mark.api
def test_while_games_are_on_the_night_is_not_asked_again_after_the_run(client, night):
    """A live row before the run: the run cannot settle the night, so nothing more is read."""
    night["state"]["live_rows"] = True

    with freeze_time(DURING_GAMES):
        said = _post(client)["data"]["night"]

    assert night["live_row_reads"] == [GAME_DATE] and said["final"] is False


@pytest.mark.api
def test_a_store_that_cannot_be_read_doesnt_end_the_night(client, night, monkeypatch):
    """It may have been complete before this run; the night's own look at the scoreboard still finds it."""
    def broken(game_date, settle_minutes=None):
        raise RuntimeError("relation nba.live_game_score_snapshots does not exist")

    monkeypatch.setattr(live_game_stats, "stored_final_games", broken)

    with freeze_time(DURING_GAMES):
        said = _post(client)["data"]["night"]

    assert night["runs"] == [GAME_DATE] and said["final"] is False


@pytest.mark.api
@pytest.mark.parametrize(
    "case",
    ["no games", "scoreboard says not yet", "before tip", "all final and stored"],
)
def test_an_answer_from_the_gate_is_quiet(client, night, case):
    """No game on, nothing read: gofer goes back to asking every 15 s
    instead of every 5 (its live-stats job rests on `quiet`)."""
    at = DURING_GAMES
    if case == "no games":
        night["state"]["schedule"] = []
    elif case == "scoreboard says not yet":
        night["state"]["schedule"] = []
        night["state"]["scoreboard_games"] = [{"game_id": "g9", "game_status": 1}]
    elif case == "before tip":
        at = BEFORE_TIP
    else:
        night["state"]["stored"] = ALL_STORED

    with freeze_time(at):
        body = _post(client)

    assert body["data"]["status"] == "skipped"
    assert body["data"]["quiet"] is True
    assert night["runs"] == []


@pytest.mark.api
def test_a_run_is_not_quiet(client, night):
    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert night["runs"] == [GAME_DATE]
    assert body["data"]["quiet"] is False


@pytest.mark.api
def test_a_run_that_lost_the_lock_is_not_quiet(client, night, monkeypatch):
    """Another run holds the lock and is reading box scores right now: a game is
    on, so the next tick must come at 5 s, not rest for 15."""
    async def locked_out(self, date_override=None, options=None, nba_date=None):
        night["runs"].append(nba_date)
        return PipelineResult(
            status=ApiStatus.SKIPPED, message="live_game_stats skipped — lock held",
            started_at="2026-03-05T01:00:00", records_processed=0, duration_seconds=0.0,
        )

    monkeypatch.setattr(LiveGameStatsPipeline, "run", locked_out)
    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert body["data"]["status"] == "skipped"
    assert body["data"]["quiet"] is False


@pytest.mark.api
@pytest.mark.parametrize("stored, final, runs", [(ONE_STILL_ON, False, 1), (ALL_STORED, True, 0)])
def test_an_answer_says_where_the_night_stands(client, night, stored, final, runs):
    """What the clock sends on to the Night object: whether the night is over, and when a final box score's
    lines last went into the game log."""
    night["state"]["stored"] = stored
    night["state"]["lines_at"] = datetime(2026, 3, 5, 0, 58, tzinfo=timezone.utc)

    with freeze_time(DURING_GAMES):
        said = _post(client)["data"]["night"]

    assert said == {"night": "2026-03-04", "final": final, "lines_at": "2026-03-05T00:58:00Z"}
    assert len(night["runs"]) == runs


@pytest.mark.api
def test_the_run_that_stores_the_last_final_says_the_night_is_over(client, night, monkeypatch):
    """Read again after the run: the night is over on the answer of the run that ended it."""
    asked = []

    def stored(game_date, settle_minutes=None):
        asked.append(len(night["runs"]))
        return ALL_STORED if night["runs"] else ONE_STILL_ON

    monkeypatch.setattr(live_game_stats, "stored_final_games", stored)
    night["state"]["scoreboard_final"] = True
    with freeze_time(DURING_GAMES):
        said = _post(client)["data"]["night"]

    assert night["runs"] == [GAME_DATE] and asked[-1] == 1
    assert said["final"] is True


@pytest.mark.api
def test_an_answer_without_the_state_is_still_an_answer(client, night):
    night["state"]["lines_at"] = RuntimeError("connection pool exhausted")

    with freeze_time(DURING_GAMES):
        body = _post(client)

    assert body["status"] == "success" and body["data"]["night"] is None


@pytest.mark.api
def test_before_the_first_tip_there_is_no_state_to_send(client, night):
    with freeze_time(BEFORE_TIP):
        body = _post(client)

    assert body["data"]["night"] is None
