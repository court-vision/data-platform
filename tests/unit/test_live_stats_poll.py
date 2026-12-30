"""
One live-stats poll, without a database: what it takes as each game's state,
how it reads the night's box scores, and what one bad read costs.

A game's clock, period, status and score are its box score's; what is stored
fills in what a box score does not carry. The box scores are read together, and
each game is stored as its read comes back.

The writers are captured rather than run. The same polls against Postgres are
tests/integration/test_live_stats_box_score_state.py.
"""

from __future__ import annotations

import threading
from contextlib import nullcontext
from datetime import date, datetime

import pytest

from core.settings import settings
from cv_core.db.models.nba import LiveGameScoreSnapshot, LivePlayerStats
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.live_game_score_snapshots import LatestSnapshot, clock_seconds
from pipelines import live_game_stats
from pipelines.availability import WriteResult
from pipelines.context import PipelineContext
from pipelines.live_game_stats import (
    LiveGameStatsPipeline,
    StoredFinalGames,
    box_score_teams,
    game_state,
    stored_state,
)

pytestmark = pytest.mark.unit

GAME_DATE = date(2026, 3, 4)
KNICKS, LAKERS, SUNS = "0022500901", "0022500902", "0022500903"


def _state(status: int = 2, period: int = 1, clock: str = "PT00M00.00S", home: int = 28, away: int = 25) -> dict:
    """A game as the tables have it (`stored_state`)."""
    return {
        "game_status": status, "period": period, "game_clock": clock,
        "home_team": "NYK", "away_team": "BOS", "home_score": home, "away_score": away,
    }


def _box(status: int = 2, period: int = 2, clock: str = "PT04M41.00S", home: int = 49, away: int = 51,
         players: list[dict] | None = None) -> dict:
    return {
        "gameStatus": status, "period": period, "gameClock": clock,
        "homeTeam": {"teamTricode": "NYK", "score": home, "players": players or []},
        "awayTeam": {"teamTricode": "BOS", "score": away, "players": []},
    }


def _player(person_id: int, points: int = 10) -> dict:
    return {
        "status": "ACTIVE", "personId": person_id, "firstName": "Player", "familyName": str(person_id),
        "statistics": {"minutes": "PT20M00.00S", "minutesCalculated": "PT20M", "points": points},
    }


# ---------------------------------------------------------------------------
# game_state: the box score's word, what is stored for the rest
# ---------------------------------------------------------------------------


def test_the_box_score_is_the_games_clock_period_status_and_score() -> None:
    assert game_state(_state(), _box()) == {
        "game_status": 2, "period": 2, "game_clock": "PT04M41.00S",
        "home_team": "NYK", "away_team": "BOS", "home_score": 49, "away_score": 51,
    }


@pytest.mark.parametrize(
    ("stored", "box", "status"),
    [
        (1, 2, 2),   # tipped
        (2, 3, 3),   # the buzzer
        (3, 2, 2),   # taken back after a review
        (1, 1, 1),
        (2, None, 2),
        (3, "Final", 3),
    ],
)
def test_the_status_is_the_box_scores_wherever_it_says_one(stored, box, status) -> None:
    assert game_state(_state(status=stored), {**_box(), "gameStatus": box})["game_status"] == status


def test_the_final_box_score_clears_the_clock() -> None:
    state = game_state(_state(status=2, period=4, clock="PT05M00.00S"), _box(3, 4, "", 110, 106))
    assert (state["game_status"], state["game_clock"], state["home_score"], state["away_score"]) == (3, "", 110, 106)


def test_a_field_the_box_score_lacks_stays_as_stored() -> None:
    """Each on its own presence, bar the two scores: one team's points from each is no margin at all."""
    box = {"homeTeam": {"score": 74, "players": []}, "awayTeam": {"players": []}}
    state = game_state(_state(period=3, clock="PT07M00.00S", home=70, away=66), box)

    assert (state["game_status"], state["period"], state["game_clock"]) == (2, 3, "PT07M00.00S")
    assert (state["home_score"], state["away_score"]) == (70, 66)
    assert (state["home_team"], state["away_team"]) == ("NYK", "BOS")


def test_what_is_stored_of_a_game_is_its_newest_snapshot_or_nothing_yet() -> None:
    assert stored_state(("SAS", "DAL"), None) == {
        "home_team": "SAS", "away_team": "DAL", "home_score": 0, "away_score": 0,
        "period": None, "game_clock": None, "game_status": 1,
    }
    state = stored_state(("SAS", "DAL"), LatestSnapshot(2, 3, "PT07M00.00S", 70, 66, datetime(2026, 3, 5, 2, 0)))
    assert (state["home_team"], state["game_status"], state["period"], state["game_clock"]) == ("SAS", 2, 3, "PT07M00.00S")
    assert (state["home_score"], state["away_score"]) == (70, 66)
    assert stored_state(None, None)["home_team"] == ""      # a preseason game: its box score names the teams


def _stored(status: int, period: int, score: int, clock: str | None = None) -> LatestSnapshot:
    """A stored snapshot with `score` points on the board, all of them the home team's: only the sum counts here."""
    return LatestSnapshot(status, period, clock, score, 0, datetime(2026, 3, 5, 1, 0))


@pytest.mark.parametrize(
    ("clock", "seconds"),
    [("PT06M30.00S", 390.0), ("PT00M04.70S", 4.7), ("PT12M00.00S", 720.0), ("PT00M00.00S", 0.0),
     ("", None), (None, None), ("Final", None), (390, None)],
)
def test_a_game_clock_is_the_seconds_left_in_its_period(clock, seconds) -> None:
    assert clock_seconds(clock) == seconds


# ---------------------------------------------------------------------------
# A poll
# ---------------------------------------------------------------------------


class _NoRows:
    """Stands in for a DELETE query: accepts the filter, removes nothing."""

    def where(self, *_):
        return self

    def execute(self):
        return 0


class Poll:
    """LiveGameStatsPipeline.execute over a faked NBA, its writes captured."""

    def __init__(self, monkeypatch):
        self.slate: dict[str, tuple[str, str]] = {}               # nba.games for the night: game id -> its teams
        self.boxes: dict = {}
        self.read: list[str] = []
        self.stored: dict[str, tuple[dict, list[dict]]] = {}      # game id -> (state, lines)
        self.first_snapshots: list[dict] = []
        self.handed: list[list] = []
        self.latest: dict[str, LatestSnapshot] = {}
        self.final_lines: dict[str, tuple[list[dict], dict[int, str]]] = {}   # game id -> (lines, teams)

        monkeypatch.setattr(LivePlayerStats, "delete", classmethod(lambda cls: _NoRows()))
        monkeypatch.setattr(LiveGameScoreSnapshot, "delete", classmethod(lambda cls: _NoRows()))
        monkeypatch.setattr(Game, "get_games_on_date", classmethod(
            lambda cls, _d: [Game(game_id=game_id, home_team=home, away_team=away)
                             for game_id, (home, away) in self.slate.items()]))
        monkeypatch.setattr(live_game_stats.db, "atomic", nullcontext)
        monkeypatch.setattr(live_game_stats, "store_game", self._store_game)
        monkeypatch.setattr(live_game_stats, "store_final_lines", self._store_final_lines)
        monkeypatch.setattr(
            LiveGameScoreSnapshot, "record_snapshot",
            classmethod(lambda cls, game_meta, **kw: self.first_snapshots.append(game_meta)),
        )
        monkeypatch.setattr(LiveGameScoreSnapshot, "latest_by_game", classmethod(self._latest_by_game))
        monkeypatch.setattr(
            live_game_stats, "record_boxscore",
            lambda game_date, boxes, **kw: self.handed.append(boxes) or WriteResult(),
        )

    def _store_game(self, game_id, game_date, state, lines, run_id) -> int:
        self.stored[game_id] = (dict(state), lines)
        return len(lines)

    def _store_final_lines(self, game_id, game_date, lines, teams, run_id) -> int:
        self.final_lines[game_id] = (lines, dict(teams))
        return len(lines)

    def _latest_by_game(self, _cls, game_ids):
        return {game_id: self.latest[game_id] for game_id in game_ids if game_id in self.latest}

    def box_score(self, game_id):
        self.read.append(game_id)
        box = self.boxes.get(game_id)
        if isinstance(box, Exception):
            raise box
        return box

    def run(self, named: bool = True) -> PipelineContext:
        """One poll, asked for every game there is a box score of (or for none in particular)."""
        pipeline = LiveGameStatsPipeline()
        pipeline.nba_extractor.get_live_box_score = self.box_score
        ctx = PipelineContext("live_game_stats", nba_date=GAME_DATE,
                              options={"games": list(self.boxes)} if named else {})
        pipeline.execute(ctx)
        return ctx


@pytest.fixture
def poll(monkeypatch) -> Poll:
    return Poll(monkeypatch)


def _three_games(poll: Poll) -> None:
    poll.boxes = {
        KNICKS: _box(2, 2, "PT04M41.00S", 49, 51, [_player(1)]),
        LAKERS: _box(2, 3, "PT11M02.00S", 60, 58, [_player(2)]),
        SUNS: _box(3, 4, "", 110, 106, [_player(3)]),
    }


def test_each_game_is_stored_under_its_own_box_scores_state(poll) -> None:
    _three_games(poll)

    ctx = poll.run()

    assert ctx.records_processed == 3
    assert {game_id: (state["game_status"], state["period"], state["game_clock"])
            for game_id, (state, _) in poll.stored.items()} == {
        KNICKS: (2, 2, "PT04M41.00S"), LAKERS: (2, 3, "PT11M02.00S"), SUNS: (3, 4, ""),
    }
    assert [line["player_id"] for _, lines in poll.stored.values() for line in lines].count(1) == 1


def test_a_final_game_goes_to_the_game_log_with_its_teams_and_a_live_one_does_not(poll) -> None:
    _three_games(poll)

    poll.run()

    # SUNS is the final one: its lines, each under the team the box score lists him for
    assert list(poll.final_lines) == [SUNS]
    lines, teams = poll.final_lines[SUNS]
    assert lines == poll.stored[SUNS][1]
    assert set(teams) >= {line["player_id"] for line in lines} and set(teams.values()) <= {"NYK", "BOS"}


def test_box_score_teams_lists_every_player_under_his_side() -> None:
    box = _box(players=[_player(1), _player(2)])
    box["awayTeam"]["players"] = [_player(3)]
    assert box_score_teams(box) == {1: "NYK", 2: "NYK", 3: "BOS"}


def test_the_nights_box_scores_are_read_together(poll) -> None:
    """In turn, the third read would never start while the first two wait for it."""
    _three_games(poll)
    boxes = dict(poll.boxes)
    on_the_wire = threading.Barrier(3, timeout=5)
    readers = set()

    class Held(dict):
        def get(self, game_id):
            readers.add(threading.current_thread().name)
            on_the_wire.wait()  # every read is out before any comes back
            return boxes[game_id]

    poll.boxes = Held(boxes)

    assert poll.run().records_processed == 3
    assert sorted(poll.read) == [KNICKS, LAKERS, SUNS]
    assert len(readers) == 3 and all(name.startswith("live-box-score") for name in readers)


def test_the_writes_stay_on_the_polls_own_thread(poll, monkeypatch) -> None:
    """Peewee's connection belongs to the thread that runs the pipeline; only the reads leave it."""
    _three_games(poll)
    writers = set()
    store = poll._store_game

    def watched(*args):
        writers.add(threading.current_thread())
        return store(*args)

    monkeypatch.setattr(live_game_stats, "store_game", watched)
    poll.run()

    assert writers == {threading.current_thread()}


def test_one_worker_reads_them_in_turn_on_the_polls_thread(poll, monkeypatch) -> None:
    monkeypatch.setattr(settings, "live_box_score_workers", 1)
    _three_games(poll)
    boxes = dict(poll.boxes)
    readers = set()

    class Watched(dict):
        def get(self, game_id):
            readers.add(threading.current_thread())
            return boxes[game_id]

    poll.boxes = Watched(boxes)

    assert poll.run().records_processed == 3
    assert poll.read == [KNICKS, LAKERS, SUNS]
    assert readers == {threading.current_thread()}


def test_a_slow_box_score_holds_up_no_other_games_write(poll, monkeypatch) -> None:
    """Each game is stored as its read comes back; they are handed on in the order asked all the same."""
    _three_games(poll)
    poll.boxes[LAKERS] = _box(1, 0, "", 0, 0, [])       # the file is up before the tip
    boxes = dict(poll.boxes)
    others_stored = threading.Event()
    store = poll._store_game

    def counted(*args):
        written = store(*args)
        if len(poll.stored) == 2:
            others_stored.set()
        return written

    monkeypatch.setattr(live_game_stats, "store_game", counted)

    class SlowKnicks(dict):
        def get(self, game_id):
            if game_id == KNICKS:
                assert others_stored.wait(5), "the other two games waited for this read"
            return boxes[game_id]

    poll.boxes = SlowKnicks(boxes)
    poll.run()

    assert list(poll.stored) == [LAKERS, SUNS, KNICKS] or list(poll.stored) == [SUNS, LAKERS, KNICKS]
    (handed,) = poll.handed
    assert [(game_id, tipped) for game_id, _, tipped in handed] == [(KNICKS, True), (LAKERS, False), (SUNS, True)]
    assert handed[0][1] is boxes[KNICKS]


@pytest.mark.parametrize("workers", [8, 1])
def test_one_games_failed_read_still_stores_the_others_then_fails_the_run(poll, monkeypatch, workers) -> None:
    """Read in turn, the games after the failure were not read at all that poll. The run
    still fails, as it did: nothing a failed run wrote counts toward a settled game."""
    monkeypatch.setattr(settings, "live_box_score_workers", workers)
    _three_games(poll)
    poll.boxes[KNICKS] = RuntimeError("NBA live BoxScore connection error")

    with pytest.raises(RuntimeError, match="connection error"):
        poll.run()

    assert sorted(poll.stored) == [LAKERS, SUNS]
    (handed,) = poll.handed
    assert [game_id for game_id, _, _ in handed] == [LAKERS, SUNS]


def test_the_nights_first_poll_gives_every_game_of_it_a_snapshot(poll) -> None:
    """The whole night is on the sheet from the first game's first read: LAKERS and SUNS are hours off."""
    poll.slate = {KNICKS: ("NYK", "BOS"), LAKERS: ("LAL", "POR"), SUNS: ("PHX", "SAS")}
    poll.latest = {SUNS: _stored(1, 0, 0)}      # it has one
    poll.boxes = {KNICKS: _box(1, 0, "", 0, 0, [])}

    poll.run()

    assert poll.read == [KNICKS]
    assert [(meta["home_team"], meta["game_status"], meta["home_score"]) for meta in poll.first_snapshots] == [
        ("LAL", 1, 0)], "KNICKS has its box score's"


def test_a_box_score_that_is_not_up_yet_is_no_failure_and_one_of_a_tipped_game_is(poll) -> None:
    poll.boxes = {KNICKS: None, LAKERS: None}
    poll.latest = {LAKERS: _stored(2, 1, 10)}

    ctx = poll.run()

    assert ctx.skip_reasons == {"not_started": 1} and ctx.failure_reasons == {"live_box_score_unavailable": 1}
    assert poll.stored == {} and poll.handed == [], "nothing of what is stored changes without a box score"


def test_a_run_that_names_no_games_reads_tonights_that_are_not_stored(poll, monkeypatch) -> None:
    poll.slate = {KNICKS: ("NYK", "BOS"), LAKERS: ("LAL", "POR")}
    monkeypatch.setattr(live_game_stats, "stored_final_games",
                        lambda _d: StoredFinalGames(frozenset({KNICKS}), False))

    poll.run(named=False)

    assert poll.read == [LAKERS]
