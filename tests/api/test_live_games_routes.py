"""
The routes gofer's clock reads the live games by: the list of what is coming (GET /v1/internal/live-games/nba),
and the read of the games it names (POST /v1/internal/live-games/nba).

The clock decides when a game is read. What is held here is what an answer says and what a call does: a game that
is stored for good isn't read again, one of another day isn't read today, and whatever part of an answer can't be
read back leaves the rest of it as it was. The database and the NBA are faked at the services' and the pipeline's
boundary; tests/integration/test_live_games.py runs the same routes over Postgres, a whole night at a time.
"""

from __future__ import annotations

import os
from datetime import date, datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient
from freezegun import freeze_time

from api.v1 import live_games as routes, pipelines as by_hand
from cv_core.db.models.nba.live_player_stats import LivePlayerStats
from pipelines.live_game_stats import LiveGameStatsPipeline, StoredFinalGames
from schemas.common import ApiStatus
from schemas.flows import NightState
from schemas.live_stats import LiveGame, LiveGames
from schemas.pipeline import PipelineResult
from services.steps import live_games
from services.steps.live_games import Asked, Standing

pytestmark = pytest.mark.api

READ = "/v1/internal/live-games/nba"
BY_HAND = "/v1/internal/pipelines/live-stats"
GAME_DATE = date(2026, 3, 4)
NOW = "2026-03-05T01:00:00Z"        # 20:00 ET; g1 tipped at 19:00, g2 tips at 21:00
FIRST_TIP = datetime(2026, 3, 5, 0, 0, tzinfo=timezone.utc)
SECOND_TIP = datetime(2026, 3, 5, 2, 0, tzinfo=timezone.utc)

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


class Night:
    """Two games tonight. What the routes read of it, to change, and what they did."""

    def __init__(self):
        self.stands = {"g1": "on", "g2": "ahead"}
        self.stands_after = None            # what a run leaves, when it isn't what was there
        self.over = False
        self.scheduled = True
        self.sheet: dict | Exception = SHEET
        self.plays: list[str] | Exception = []
        self.lines_at: datetime | Exception | None = None
        self.broken = False                 # how the games stand can't be read
        self.outcome = ApiStatus.SUCCESS
        self.runs: list[tuple[date, list[str]]] = []
        self.did: list[str] = []

    def held(self, _now, games) -> Asked:
        read = [game for game in games if game in self.stands and self.stands[game] != "stored"]
        return Asked(GAME_DATE, {"g1": FIRST_TIP, "g2": SECOND_TIP}, read, frozenset(self.stands), self.scheduled)

    def stand(self, night, games) -> Standing:
        assert night == GAME_DATE and set(games) == set(self.stands)
        if self.broken:
            raise RuntimeError("connection reset")
        self.did.append("stand")
        return Standing(self.stands_after if self.runs and self.stands_after else self.stands, self.over)

    async def run(self, _pipeline, date_override=None, options=None, nba_date=None) -> PipelineResult:
        self.runs.append((nba_date, options["games"]))
        self.did.append("run")
        return PipelineResult(status=self.outcome, message=f"live_game_stats {self.outcome}",
                              started_at="2026-03-05T01:00:00", records_processed=40, duration_seconds=1.5)

    def finalize(self, _cls, night, stale_minutes) -> int:
        assert (night, stale_minutes) == (GAME_DATE, 30)
        self.did.append("finalize")
        return 0

    def read_sheet(self, night, games) -> dict:
        assert night == GAME_DATE and set(games) == set(self.stands)
        self.did.append("sheet")
        return self._said(self.sheet)

    def plays_due(self, games) -> list[str]:
        return [game.game_id for game in games if game.game_id in self._said(self.plays)]

    def state(self, night, final) -> NightState:
        return NightState(night=night, final=final, lines_at=self._said(self.lines_at))

    @staticmethod
    def _said(what):
        if isinstance(what, Exception):
            raise what
        return what


@pytest.fixture
def night(monkeypatch) -> Night:
    night = Night()

    async def same_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(routes, "run_in_db_thread", same_thread)
    monkeypatch.setattr(by_hand, "run_in_db_thread", same_thread)
    monkeypatch.setattr(live_games, "held_to_tonight", night.held)
    monkeypatch.setattr(live_games, "stand", night.stand)
    monkeypatch.setattr(LiveGameStatsPipeline, "run", lambda self, **asked: night.run(self, **asked))
    monkeypatch.setattr(LivePlayerStats, "finalize_stale_by_time", classmethod(night.finalize))
    monkeypatch.setattr(routes, "live_sheet", night.read_sheet)
    monkeypatch.setattr(routes, "plays_due", night.plays_due)
    monkeypatch.setattr(routes, "night_state", night.state)
    return night


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(routes.router, prefix="/v1/internal")
    app.include_router(by_hand.router, prefix="/v1/internal")
    # Build the routes' dependants before freeze_time swaps `date` for FakeDate.
    list(iter_route_contexts(app.routes))
    return TestClient(app, headers={"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"})


def _read(client, *games: str) -> dict:
    with freeze_time(NOW):
        res = client.post(READ, json={"games": list(games)})
    assert res.status_code == 200, res.text
    return res.json()


# ---- a read ---------------------------------------------------------------------------------


def test_the_games_named_are_read_and_the_answer_is_the_night_they_left(client, night):
    """What gofer does with it: the sheet to the live wire, each game's stand to its own clock."""
    body = _read(client, "g1")

    assert night.runs == [(GAME_DATE, ["g1"])]
    # The sheet and the stands are read once the run and the time-based finalize are through.
    assert night.did == ["run", "finalize", "stand", "sheet"]
    data = body["data"]
    assert (body["status"], data["status"], data["records_processed"]) == ("success", "success", 40)
    assert data["sheet"] == SHEET
    assert data["games"] == [
        {"game_id": "g1", "starts_at": "2026-03-05T00:00:00Z", "stands": "on"},
        {"game_id": "g2", "starts_at": "2026-03-05T02:00:00Z", "stands": "ahead"},
    ]
    assert (data["games_total"], data["all_games_complete"], data["quiet"]) == (2, False, False)


def test_a_game_that_is_stored_is_not_read_again_and_the_answer_says_it_is(client, night):
    """The answer that said so first may have been lost: the clock asks once more and hears it."""
    night.stands = {"g1": "stored", "g2": "stored"}
    night.over = True

    body = _read(client, "g1", "g2")

    assert night.runs == [] and "finalize" not in night.did
    data = body["data"]
    assert (body["status"], data["status"], data["sheet"], data["records_processed"]) == ("success", "skipped", None, 0)
    assert {game["stands"] for game in data["games"]} == {"stored"} and data["all_games_complete"] is True
    assert data["night"] == {"night": "2026-03-04", "final": True, "lines_at": None}


def test_the_read_that_stores_the_last_final_says_the_night_is_over(client, night):
    night.stands = {"g1": "stored", "g2": "final"}
    night.stands_after = {"g1": "stored", "g2": "stored"}
    night.over = True
    night.lines_at = datetime(2026, 3, 5, 0, 58, tzinfo=timezone.utc)

    said = _read(client, "g2")["data"]

    assert night.runs == [(GAME_DATE, ["g2"])]
    assert said["night"] == {"night": "2026-03-04", "final": True, "lines_at": "2026-03-05T00:58:00Z"}


def test_a_game_that_is_final_and_not_yet_stored_leaves_the_night_open(client, night):
    night.stands = {"g1": "final", "g2": "final"}

    said = _read(client, "g1", "g2")["data"]

    assert said["all_games_complete"] is True and said["night"]["final"] is False


def test_a_night_nba_games_has_nothing_of_has_no_state_to_tell(client, night):
    """The preseason: its games are read live, and no flow runs its nights."""
    night.scheduled = False

    said = _read(client, "g1")["data"]

    assert said["night"] is None and said["sheet"] == SHEET


@pytest.mark.parametrize("due,sheet,said", [
    (["g1", "g9"], SHEET, ["g1"]),
    ([], SHEET, None),
    (RuntimeError("relation nba.game_play_feeds does not exist"), SHEET, None),
    (["g1"], RuntimeError("no sheet"), None),
], ids=["in-play", "none-due", "cannot-be-read", "no-sheet"])
def test_a_run_names_the_games_whose_plays_are_due(client, night, due, sheet, said):
    night.plays, night.sheet = due, sheet

    body = _read(client, "g1")

    assert body["status"] == "success" and body["data"]["plays_due"] == said


@pytest.mark.parametrize("sheet", [
    RuntimeError("connection reset"),
    {**SHEET, "lines": [{**SHEET["lines"][0], "fpts": "not a number"}]},
], ids=["cannot-be-read", "does-not-hold-together"])
def test_a_sheet_that_fails_leaves_the_answer_as_it_was(client, night, sheet):
    night.sheet = sheet

    body = _read(client, "g1")

    assert body["status"] == "success" and body["data"]["sheet"] is None
    assert body["data"]["records_processed"] == 40 and body["data"]["games"][0]["stands"] == "on"


def test_an_answer_that_cannot_say_how_the_games_stand_says_nothing_of_them(client, night):
    """Null, and not an empty list, which would have the clock let go of every game."""
    night.broken = True

    body = _read(client, "g1")

    assert night.runs and body["data"]["sheet"] == SHEET
    assert body["data"]["games"] is None and body["data"]["night"] is None


def test_an_answer_without_the_nights_state_has_the_games_asked_for_again(client, night):
    """The clock lets go of a stored game, and only the last one's answer tells the night's flow that it is over."""
    night.stands_after, night.over = {"g1": "stored", "g2": "stored"}, True
    night.lines_at = RuntimeError("connection pool exhausted")

    body = _read(client, "g1")

    assert body["status"] == "success" and body["data"]["sheet"] == SHEET
    assert body["data"]["night"] is None and body["data"]["games"] is None

    night.lines_at = None
    said = _read(client, "g1")["data"]
    assert said["night"]["final"] is True and {game["stands"] for game in said["games"]} == {"stored"}


@pytest.mark.parametrize("outcome", [ApiStatus.ERROR, ApiStatus.SKIPPED])
def test_a_run_that_failed_or_lost_the_lock_still_says_how_the_games_stand(client, night, outcome):
    """One game's box score failed, or another run is at it: the others are stored, and the clock goes on."""
    night.outcome = outcome

    body = _read(client, "g1")

    assert body["status"] == body["data"]["status"] == outcome
    assert body["data"]["sheet"] == SHEET and body["data"]["games"][0]["stands"] == "on"
    assert body["data"]["quiet"] is False


def test_a_read_says_which_games(client):
    assert client.post(READ).status_code == 422


def test_the_reads_take_the_pipeline_token(client):
    for method, path in (("GET", READ), ("POST", READ), ("POST", BY_HAND)):
        assert client.request(method, path, json={"games": []}, headers={"Authorization": "Bearer no"}).status_code == 401


# ---- a read by hand, and a clock from before it named its games --------------------------------


def test_a_call_that_names_no_games_reads_those_that_are_on_or_about_to_be(client, night, monkeypatch):
    monkeypatch.setattr(live_games, "due", lambda now: ["g1"] if now.isoformat().startswith("2026-03-05T01") else [])

    with freeze_time(NOW):
        body = client.post(BY_HAND).json()

    assert night.runs == [(GAME_DATE, ["g1"])] and body["data"]["quiet"] is False


def test_with_no_game_on_it_is_quiet(client, night, monkeypatch):
    """The clock that doesn't name its games then asks every 15 s instead of every 5."""
    monkeypatch.setattr(live_games, "due", lambda now: [])

    with freeze_time(NOW):
        body = client.post(BY_HAND).json()

    assert night.runs == [] and body["status"] == "success"
    assert (body["data"]["status"], body["data"]["quiet"]) == ("skipped", True)


# ---- the list ------------------------------------------------------------------------------


def test_the_list_is_the_sports_own(client, night, monkeypatch):
    asked = []

    def coming(now):
        asked.append(now)
        return LiveGames(games=[LiveGame(game_id="g1", starts_at=FIRST_TIP, stands="on")],
                         night=NightState(night=GAME_DATE, final=False))

    monkeypatch.setitem(routes.COMING, "nba", coming)
    with freeze_time(NOW):
        body = client.get(READ).json()

    assert asked == [datetime(2026, 3, 5, 1, 0, tzinfo=timezone.utc)]
    assert body["data"] == {
        "games": [{"game_id": "g1", "starts_at": "2026-03-05T00:00:00Z", "stands": "on"}],
        "night": {"night": "2026-03-04", "final": False, "lines_at": None},
    }


def test_a_sport_nobody_reads_live_has_no_list(client):
    assert client.get("/v1/internal/live-games/curling").status_code == 422


# ---- the store's word on a night ----------------------------------------------------------


@pytest.mark.parametrize(
    ("stored", "games", "over"),
    [
        (StoredFinalGames(frozenset(), False), {"g1", "g2"}, False),  # no run yet tonight
        (StoredFinalGames(frozenset({"g1"}), False), {"g1", "g2"}, False),
        (StoredFinalGames(frozenset({"g1", "g2"}), False), {"g1", "g2"}, True),
        (StoredFinalGames(frozenset(), False), set(), False),  # no games, no night
        # Every game settled, but some row of the date is still live.
        (StoredFinalGames(frozenset({"g1"}), True), {"g1"}, False),
    ],
)
def test_a_night_is_over_once_its_every_game_is_settled_and_no_row_is_live(stored, games, over):
    assert stored.holds(games) is over
