"""
Where a live poll gets a game's clock, status and score, and what it costs.

They are the box score's, read in the same poll. The NBA's scoreboard file moves
about once in ten minutes (the median gap between changes was 600 s in every
game of 2026-11-09) while the box scores change on nearly every read, and a box
score says first that its game has tipped and that it is final. A poll without
its box score changes nothing of what is stored.

The same polls are also what a run costs: the night's box scores are read
together rather than in turn, and a game is written in three statements rather
than three a player.

These run the real pipeline against Postgres, one poll at a time under
freeze_time, with the NBA extractor faked.
"""

from __future__ import annotations

import threading
from datetime import date, datetime, time

import pytest
from freezegun import freeze_time

from core.settings import settings
from db.base import db
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.live_game_score_snapshots import LatestSnapshot, LiveGameScoreSnapshot
from cv_core.db.models.nba.live_player_stats import LivePlayerStats
from cv_core.db.models.nba.players import Player
from pipelines.live_game_stats import (
    LiveGameStatsPipeline,
    box_score_lines,
    ensure_players,
    store_game,
    stored_final_games,
)
from schemas.common import ApiStatus

pytestmark = pytest.mark.integration

GAME_DATE = date(2026, 3, 4)
KNICKS = "0022500901"
LAKERS = "0022500902"
SUNS = "0022500903"
BRUNSON = 1628973
HART = 1628404
TOWNS = 1626157
JAMES = 2544
BOOKER = 1626164


def _player(person_id: int, name: str, points: int = 0, minutes: str = "PT30M00.00S") -> dict:
    first, family = name.split(" ", 1)
    return {
        "status": "ACTIVE",
        "personId": person_id,
        "firstName": first,
        "familyName": family,
        "statistics": {"minutes": minutes, "minutesCalculated": "PT30M", "points": points},
    }


def _scheduled(*game_ids: str) -> None:
    """Give each of these games of the night its row in nba.games."""
    for game_id in game_ids:
        Game.create(game_id=game_id, game_date=GAME_DATE, season="2025-26", home_team="NYK", away_team="BOS",
                    start_time_et=time(19, 0))


def _box(status: int, period: int, clock: str, home: int, away: int, players: list[dict]) -> dict:
    """One game's live box score file."""
    return {
        "gameStatus": status, "period": period, "gameClock": clock,
        "homeTeam": {"teamTricode": "NYK", "score": home, "players": players},
        "awayTeam": {"teamTricode": "BOS", "score": away, "players": []},
    }


class Feed:
    """The NBA as one poll reads it: `boxes` is game id -> `_box`, None for a box score that cannot be had, or
    an Exception its read raises. A poll asks for every game in it."""

    def __init__(self):
        self.boxes: dict[str, dict | None | Exception] = {}
        self.read: list[str] = []

    def poll(self, at: str, *games: str):
        pipeline = LiveGameStatsPipeline()

        def box_score(game_id):
            self.read.append(game_id)
            box = self.boxes.get(game_id)
            if isinstance(box, Exception):
                raise box
            return box

        pipeline.nba_extractor.get_live_box_score = box_score
        with freeze_time(at):
            return pipeline._run_sync(nba_date=GAME_DATE, options={"games": list(games) or list(self.boxes)})


def _row(player_id: int) -> LivePlayerStats:
    return LivePlayerStats.get(LivePlayerStats.player == player_id)


def _snapshots(game_id: str) -> list[tuple]:
    return [
        (s.game_status, s.period, s.game_clock, s.home_score, s.away_score)
        for s in LiveGameScoreSnapshot.select()
        .where(LiveGameScoreSnapshot.game_id == game_id)
        .order_by(LiveGameScoreSnapshot.captured_at, LiveGameScoreSnapshot.id)
    ]


@pytest.fixture(autouse=True)
def fifteen_minutes(monkeypatch):
    monkeypatch.setattr(settings, "live_stats_settle_minutes", 15)


# ---------------------------------------------------------------------------
# The clock, the status and the score are the box score's
# ---------------------------------------------------------------------------


def test_a_row_and_its_snapshot_carry_the_box_scores_clock_and_score(integration_db):
    feed = Feed()
    feed.boxes[KNICKS] = _box(2, 2, "PT04M41.00S", 49, 51, [_player(BRUNSON, "Jalen Brunson", 14)])

    assert feed.poll("2026-03-05T01:00:00").status == ApiStatus.SUCCESS

    row = _row(BRUNSON)
    assert (row.game_status, row.period, row.game_clock, row.pts) == (2, 2, "PT04M41.00S", 14)
    assert _snapshots(KNICKS) == [(2, 2, "PT04M41.00S", 49, 51)]
    snapshot = LiveGameScoreSnapshot.get()
    assert (snapshot.home_team, snapshot.away_team) == ("NYK", "BOS")


def test_a_row_says_who_is_on_the_court_while_a_period_is_played(integration_db):
    def lines(status: int, clock: str, *on: int, period: int = 2) -> dict:
        players = [_player(HART, "Josh Hart", 14), _player(TOWNS, "Karl-Anthony Towns", 6)]
        # The box score writes the mark as "1" or "0"
        return _box(status, period, clock, 49, 51, [{**p, "oncourt": "1" if p["personId"] in on else "0"} for p in players])

    def on_court() -> set[int]:
        return {row.player_id for row in LivePlayerStats.select().where(LivePlayerStats.on_court)}

    feed = Feed()
    feed.boxes[KNICKS] = lines(2, "PT04M41.00S", HART)
    feed.poll("2026-03-05T01:00:00")
    assert on_court() == {HART}

    feed.boxes[KNICKS] = lines(2, "PT04M20.00S", TOWNS)          # a substitution
    feed.poll("2026-03-05T01:00:05")
    assert on_court() == {TOWNS}

    feed.boxes[KNICKS] = lines(2, "PT00M00.00S", TOWNS)          # the last five stay marked through a break
    feed.poll("2026-03-05T01:05:00")
    assert on_court() == set()

    for period, whole, begun in ((3, "PT12M00.00S", "PT11M52.00S"), (5, "PT05M00.00S", "PT04M58.00S")):
        feed.boxes[KNICKS] = lines(2, whole, TOWNS, period=period)       # which soon has the next period's clock
        feed.poll(f"2026-03-05T01:1{period}:00")
        assert on_court() == set()

        feed.boxes[KNICKS] = lines(2, begun, HART, period=period)    # and then it starts
        feed.poll(f"2026-03-05T01:1{period}:05")
        assert on_court() == {HART}

    feed.boxes[KNICKS] = lines(2, "PT05M00.00S", TOWNS, period=4)        # five minutes left is no break in the fourth
    feed.poll("2026-03-05T01:16:00")
    assert on_court() == {TOWNS}

    feed.boxes[KNICKS] = lines(3, "PT00M00.00S", TOWNS)          # and after the final
    feed.poll("2026-03-05T01:30:00")
    assert on_court() == set()

    feed.boxes[KNICKS] = lines(2, "PT00M04.00S", TOWNS)          # and a line nothing writes any more lets go of him
    feed.poll("2026-03-05T01:31:00")
    assert on_court() == {TOWNS}
    with freeze_time("2026-03-05T02:31:00"):
        LivePlayerStats.finalize_stale_by_time(GAME_DATE, stale_minutes=30)
    assert on_court() == set()


def test_a_game_is_final_from_its_box_scores_final_and_settles_from_then(integration_db):
    feed = Feed()
    feed.boxes[KNICKS] = _box(2, 4, "PT00M08.00S", 108, 106, [_player(BRUNSON, "Jalen Brunson", 30)])
    feed.poll("2026-03-05T03:00:00")

    feed.boxes[KNICKS] = _box(3, 4, "", 110, 106, [_player(BRUNSON, "Jalen Brunson", 32)])
    feed.poll("2026-03-05T03:00:30")
    row = _row(BRUNSON)
    assert (row.game_status, row.game_clock, row.pts) == (3, None, 32)
    assert _snapshots(KNICKS)[-1] == (3, 4, None, 110, 106)
    assert stored_final_games(GAME_DATE).settled == frozenset()

    # Past the margin, counted from the box score's final, the game is settled.
    feed.poll("2026-03-05T03:16:00")
    assert stored_final_games(GAME_DATE).settled == {KNICKS}


def test_a_box_score_without_the_games_state_leaves_what_is_stored(integration_db):
    """Each field on its own presence: a file with only its players changes nothing else."""
    feed = Feed()
    feed.boxes[KNICKS] = _box(2, 3, "PT07M00.00S", 70, 66, [_player(BRUNSON, "Jalen Brunson", 18)])
    feed.poll("2026-03-05T02:00:00")
    feed.boxes[KNICKS] = {
        "homeTeam": {"players": [_player(BRUNSON, "Jalen Brunson", 20)], "score": 74},  # one score only
        "awayTeam": {"players": []},
    }

    feed.poll("2026-03-05T02:00:05")

    row = _row(BRUNSON)
    assert (row.game_status, row.period, row.game_clock, row.pts) == (2, 3, "PT07M00.00S", 20)
    assert _snapshots(KNICKS) == [(2, 3, "PT07M00.00S", 70, 66)] * 2


# ---------------------------------------------------------------------------
# Which games a poll reads
# ---------------------------------------------------------------------------


def test_a_poll_reads_the_games_it_is_asked_for_and_puts_the_whole_night_on_the_sheet(integration_db):
    """The late games are nobody's to read for hours, and the screens have them from the first poll on."""
    _scheduled(KNICKS, LAKERS, SUNS)
    feed = Feed()
    feed.boxes = {KNICKS: _box(2, 1, "PT09M30.00S", 6, 4, [_player(BRUNSON, "Jalen Brunson", 4)]),
                  LAKERS: _box(1, 0, "", 0, 0, [])}

    for at in ("2026-03-05T00:13:00", "2026-03-05T00:13:05"):
        feed.poll(at, KNICKS)

    assert feed.read == [KNICKS, KNICKS]
    assert _snapshots(LAKERS) == _snapshots(SUNS) == [(1, None, None, 0, 0)]     # once, not at every poll
    first = LiveGameScoreSnapshot.get(LiveGameScoreSnapshot.game_id == SUNS)
    assert (first.home_team, first.away_team) == ("NYK", "BOS")


def test_a_run_that_is_asked_for_no_games_in_particular_reads_those_not_stored(integration_db):
    """Every pipeline run at once, by hand (POST /v1/internal/pipelines/all)."""
    _scheduled(KNICKS, LAKERS)
    feed = Feed()
    feed.boxes = {KNICKS: _box(3, 4, "", 110, 106, [_player(BRUNSON, "Jalen Brunson", 32)]), LAKERS: None}
    feed.poll("2026-03-05T03:00:00")
    feed.poll("2026-03-05T03:16:00")
    feed.read.clear()

    pipeline = LiveGameStatsPipeline()
    pipeline.nba_extractor.get_live_box_score = lambda game_id: feed.read.append(game_id)
    with freeze_time("2026-03-05T03:17:00"):
        pipeline._run_sync(nba_date=GAME_DATE)

    assert feed.read == [LAKERS]


# ---------------------------------------------------------------------------
# A box score that cannot be had
# ---------------------------------------------------------------------------


def test_before_its_file_is_up_a_game_is_nothing_new(integration_db):
    """No box score exists until about half an hour before the tip."""
    _scheduled(KNICKS)
    feed = Feed()
    feed.boxes[KNICKS] = None

    for at in ("2026-03-04T23:30:00", "2026-03-04T23:30:05"):
        result = feed.poll(at)
        assert result.status == ApiStatus.SUCCESS and not result.partial
        assert result.records_skipped == 1

    assert _snapshots(KNICKS) == [(1, None, None, 0, 0)]


def test_a_missed_box_score_leaves_the_game_as_it_was(integration_db):
    feed = Feed()
    feed.boxes[KNICKS] = _box(2, 2, "PT04M41.00S", 49, 51, [_player(BRUNSON, "Jalen Brunson", 14)])
    feed.poll("2026-03-05T01:00:00")

    feed.boxes[KNICKS] = None
    result = feed.poll("2026-03-05T01:00:30")

    assert result.partial and result.records_skipped == 0, "a tipped game without its box score is a failed read"
    assert _snapshots(KNICKS) == [(2, 2, "PT04M41.00S", 49, 51)]
    assert (_row(BRUNSON).period, _row(BRUNSON).game_clock, _row(BRUNSON).pts) == (2, "PT04M41.00S", 14)


def test_a_missed_box_score_after_the_final_keeps_the_settle_margin_running(integration_db):
    feed = Feed()
    feed.boxes[KNICKS] = _box(3, 4, "", 110, 106, [_player(BRUNSON, "Jalen Brunson", 32)])
    feed.poll("2026-03-05T03:00:00")

    feed.boxes[KNICKS] = None                       # one read lost
    feed.poll("2026-03-05T03:10:00")
    assert [status for status, *_ in _snapshots(KNICKS)] == [3]

    feed.boxes[KNICKS] = _box(3, 4, "", 110, 106, [_player(BRUNSON, "Jalen Brunson", 32)])
    feed.poll("2026-03-05T03:15:30")
    assert stored_final_games(GAME_DATE).settled == {KNICKS}


def test_latest_by_game_is_each_games_newest_snapshot(integration_db):
    for minute, (game_id, status, period, clock, home, away) in enumerate([
        (KNICKS, 2, 1, "PT03M00.00S", 10, 8), (KNICKS, 2, 2, "PT04M41.00S", 50, 48), (LAKERS, 1, None, None, 0, 0),
    ]):
        LiveGameScoreSnapshot.create(
            game_id=game_id, game_date=GAME_DATE, home_team="NYK", away_team="BOS",
            home_score=home, away_score=away, period=period, game_clock=clock, game_status=status,
            captured_at=datetime(2026, 3, 5, 1, minute),
        )

    latest = LiveGameScoreSnapshot.latest_by_game([KNICKS, LAKERS, SUNS])

    assert latest == {
        KNICKS: LatestSnapshot(2, 2, "PT04M41.00S", 50, 48, datetime(2026, 3, 5, 1, 1)),
        LAKERS: LatestSnapshot(1, None, None, 0, 0, datetime(2026, 3, 5, 1, 2)),
    }
    assert LiveGameScoreSnapshot.latest_by_game([]) == {}


# ---------------------------------------------------------------------------
# What a poll costs: the reads together, a game in three statements
# ---------------------------------------------------------------------------


def _three_games(feed: Feed) -> None:
    feed.boxes = {
        KNICKS: _box(2, 2, "PT04M41.00S", 49, 51, [_player(BRUNSON, "Jalen Brunson", 14)]),
        LAKERS: _box(2, 3, "PT11M02.00S", 60, 58, [_player(JAMES, "LeBron James", 21)]),
        SUNS: _box(2, 1, "PT01M10.00S", 22, 30, [_player(BOOKER, "Devin Booker", 9)]),
    }


def test_a_nights_box_scores_are_read_together(integration_db):
    """In turn, the third read would never start while the first two wait for it."""
    feed = Feed()
    _three_games(feed)
    boxes = dict(feed.boxes)
    on_the_wire = threading.Barrier(3, timeout=5)

    class Held(dict):
        def get(self, game_id):
            on_the_wire.wait()  # every read is out before any comes back
            return boxes[game_id]

    feed.boxes = Held()

    result = feed.poll("2026-03-05T01:00:00", KNICKS, LAKERS, SUNS)

    assert result.status == ApiStatus.SUCCESS and result.records_processed == 3
    assert sorted(feed.read) == [KNICKS, LAKERS, SUNS]
    assert {(_row(p).game_id, _row(p).period) for p in (BRUNSON, JAMES, BOOKER)} == {
        (KNICKS, 2), (LAKERS, 3), (SUNS, 1),
    }


def test_one_worker_reads_them_in_turn(integration_db, monkeypatch):
    monkeypatch.setattr(settings, "live_box_score_workers", 1)
    feed = Feed()
    _three_games(feed)
    threads = set()
    boxes = dict(feed.boxes)

    class Watched(dict):
        def get(self, game_id):
            threads.add(threading.current_thread().name)
            return boxes[game_id]

    feed.boxes = Watched()

    assert feed.poll("2026-03-05T01:00:00", KNICKS, LAKERS, SUNS).records_processed == 3
    assert feed.read == [KNICKS, LAKERS, SUNS]
    assert len(threads) == 1 and not any(name.startswith("live-box-score") for name in threads)


def test_one_games_failed_read_still_stores_the_others_and_fails_the_run(integration_db):
    """Read in turn, the games after the failure were not read at all that poll."""
    feed = Feed()
    _three_games(feed)
    feed.boxes[KNICKS] = RuntimeError("NBA live BoxScore connection error")

    result = feed.poll("2026-03-05T01:00:00")

    assert result.status == ApiStatus.ERROR and "connection error" in result.error
    assert (_row(JAMES).pts, _row(BOOKER).pts) == (21, 9)
    assert LivePlayerStats.select().where(LivePlayerStats.game_id == KNICKS).count() == 0
    assert _snapshots(KNICKS) == []


def test_a_game_is_written_in_three_statements_however_many_played(integration_db, monkeypatch):
    """It was three a player: the player, a read of his line, the write."""
    lines = box_score_lines(_box(2, 2, "PT04M41.00S", 49, 51, [_player(1000 + n, f"Player {n}", n) for n in range(26)]))
    state = {"home_team": "NYK", "away_team": "BOS", "home_score": 49, "away_score": 51,
             "period": 2, "game_clock": "PT04M41.00S", "game_status": 2}
    # The first poll of a game also adds its players: one statement more, once.
    assert store_game(KNICKS, GAME_DATE, state, lines, None) == 26

    statements: list[str] = []
    execute_sql = db.execute_sql

    def counted(sql, *args, **kwargs):
        statements.append(sql.split("(")[0].strip())
        return execute_sql(sql, *args, **kwargs)

    monkeypatch.setattr(db, "execute_sql", counted)
    assert store_game(KNICKS, GAME_DATE, state, lines, None) == 26
    monkeypatch.undo()

    assert statements == [
        'INSERT INTO "nba"."live_game_score_snapshots"',
        'SELECT "t1"."id", "t1"."name" FROM "nba"."players" AS "t1" WHERE',
        'INSERT INTO "nba"."live_player_stats"',
    ]
    assert LivePlayerStats.select().count() == 26 and LiveGameScoreSnapshot.select().count() == 2


def test_a_games_snapshot_and_lines_are_written_together_or_not_at_all(integration_db):
    """One transaction: a line pointing at a player who cannot be stored takes the snapshot with it."""
    lines = box_score_lines(_box(2, 2, "PT04M41.00S", 49, 51, [_player(BRUNSON, "Jalen Brunson", 14)]))
    lines[0]["pts"] = 10 ** 9  # more than the column holds

    with pytest.raises(Exception):
        store_game(KNICKS, GAME_DATE, {"home_team": "NYK", "away_team": "BOS", "game_status": 2}, lines, None)

    assert LiveGameScoreSnapshot.select().count() == 0
    assert LivePlayerStats.select().count() == 0 and Player.select().count() == 0


def test_every_line_is_rewritten_on_every_poll_changed_or_not(integration_db):
    """The run id and time a poll leaves on a line are how a settled game is told and a stuck one finalized."""
    feed = Feed()
    feed.boxes[KNICKS] = _box(2, 2, "PT04M41.00S", 49, 51, [_player(BRUNSON, "Jalen Brunson", 14)])
    feed.poll("2026-03-05T01:00:00")
    first = _row(BRUNSON)

    feed.poll("2026-03-05T01:00:30")
    second = _row(BRUNSON)

    assert second.id == first.id and second.pts == 14
    assert second.pipeline_run_id != first.pipeline_run_id
    assert (first.last_updated, second.last_updated) == (
        datetime(2026, 3, 5, 1, 0, 0), datetime(2026, 3, 5, 1, 0, 30),
    )


# ---------------------------------------------------------------------------
# The players the lines point at
# ---------------------------------------------------------------------------


def test_ensure_players_adds_the_new_renames_the_renamed_and_leaves_the_rest(integration_db):
    then = datetime(2026, 3, 1)
    with freeze_time(then):
        Player.create(id=BRUNSON, name="Jalen Brunson", name_normalized="jalen brunson", espn_id=3934672,
                      position="G", created_at=then)
        Player.create(id=HART, name="Joshua Hart", name_normalized="joshua hart", espn_id=3062679, created_at=then)

    with freeze_time("2026-03-05T01:00:00"):
        written = ensure_players({BRUNSON: "Jalen Brunson", HART: "Josh Hart", JAMES: " LeBron James"})

    assert written == 2
    brunson, hart, james = (Player.get_by_id(pid) for pid in (BRUNSON, HART, JAMES))
    # Untouched.
    assert (brunson.updated_at, brunson.espn_id, brunson.position) == (then, 3934672, "G")
    # Renamed, and everything else about him kept.
    assert (hart.name, hart.name_normalized, hart.espn_id) == ("Josh Hart", "josh hart", 3062679)
    assert (hart.created_at, hart.updated_at) == (then, datetime(2026, 3, 5, 1))
    # New, as Player.upsert_player would have made him.
    assert (james.name, james.name_normalized, james.espn_id, james.position) == (
        " LeBron James", "lebron james", None, None,
    )
    assert ensure_players({}) == 0
    assert ensure_players({BRUNSON: "Jalen Brunson"}) == 0


def test_upsert_lines_fills_what_a_line_leaves_out_and_keeps_the_last_of_a_player_listed_twice(integration_db):
    Player.create(id=BRUNSON, name="Jalen Brunson", name_normalized="jalen brunson")

    written = LivePlayerStats.upsert_lines(
        KNICKS,
        [
            {"player_id": BRUNSON, "game_date": GAME_DATE, "pts": 10},
            {"player_id": BRUNSON, "game_date": GAME_DATE, "pts": 12, "game_status": 2, "period": 1},
        ],
    )

    row = _row(BRUNSON)
    assert written == 1
    assert (row.pts, row.reb, row.game_status, row.period, row.game_clock) == (12, 0, 2, 1, None)
    assert LivePlayerStats.upsert_lines(KNICKS, []) == 0
