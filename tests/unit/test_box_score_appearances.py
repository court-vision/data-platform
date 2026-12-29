"""
Who gets a box-score row: anyone who took the floor, however briefly.

Both writers used to skip a player whose minutes truncated to 0, which is a DNP
and also a 40-second appearance. The NBA counts the second one as a game played
(season GP goes up) and counts whatever happened in it, so it is stored, with
`min` 0. The settled pipeline (`nba.player_game_stats`) and the live one
(`nba.live_player_stats`) apply the same rule, so they agree about who played.

The two sources say "did not play" differently. The live box score lists the
whole roster, so there the clock decides. The game log lists only who played,
so there the row decides: a player sent on for a dead ball has a row with no
time on it, and the NBA counts his game.

The writers are captured rather than run: these tests are about which rows the
pipelines choose to write.
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from cv_core.db.models.nba import LiveGameScoreSnapshot, LivePlayerStats, Player, PlayerGameStats
from cv_core.db.models.nba.games import Game
from pipelines.availability import WriteResult
from pipelines.context import PipelineContext
from pipelines import live_game_stats, player_game_stats
from pipelines.live_game_stats import LiveGameStatsPipeline, StoredFinalGames
from pipelines.player_game_stats import PlayerGameStatsPipeline

GAME_DATE = date(2026, 4, 12)
GAME_ID = "0022501225"


# ---------------------------------------------------------------------------
# Settled: PlayerGameLogs -> nba.player_game_stats
# ---------------------------------------------------------------------------


def _game_log(player_id: int, name: str, minutes, **stats) -> dict:
    """One PlayerGameLogs row. MIN is minutes as a float."""
    line = dict.fromkeys(
        ("PTS", "REB", "AST", "STL", "BLK", "TOV", "FGM", "FGA", "FG3M", "FG3A", "FTM", "FTA"), 0
    )
    line.update(stats)
    return {
        "GAME_ID": GAME_ID,
        "PLAYER_ID": player_id,
        "PLAYER_NAME": name,
        "TEAM_ABBREVIATION": "NYK",
        "MIN": minutes,
        **line,
    }


@pytest.fixture
def settled_rows(monkeypatch):
    """Run PlayerGameStatsPipeline over a frame; return the rows it stored, by player."""
    stored: dict[int, dict] = {}

    monkeypatch.setattr(Game, "get_games_on_date", classmethod(lambda cls, _d: [Game(game_id=GAME_ID)]))
    monkeypatch.setattr(Player, "upsert_player", classmethod(lambda cls, **kw: None))
    monkeypatch.setattr(player_game_stats, "first_game_night", lambda *_: None)     # no earlier night to correct
    monkeypatch.setattr(
        PlayerGameStats,
        "upsert_game_stats",
        classmethod(lambda cls, player_id, stats, **kw: stored.__setitem__(player_id, stats)),
    )

    def run(rows: list[dict]) -> tuple[dict[int, dict], PipelineContext]:
        pipeline = PlayerGameStatsPipeline()
        pipeline.espn_extractor.get_player_data = lambda: {}
        pipeline.nba_extractor.get_game_logs = lambda *_: pd.DataFrame(rows)
        ctx = PipelineContext("player_game_stats", date_override=GAME_DATE)
        pipeline.execute(ctx)
        return stored, ctx

    return run


@pytest.mark.unit
def test_settled_stores_a_forty_second_appearance_with_its_stats(settled_rows) -> None:
    stored, ctx = settled_rows(
        [
            _game_log(1628969, "Mikal Bridges", 40 / 60, PTS=3, FGM=1, FGA=1, FG3M=1, FG3A=1),
            _game_log(1628973, "Jalen Brunson", 34.2, PTS=30, AST=6, FGM=10, FGA=20, FTM=10, FTA=10),
        ]
    )

    assert set(stored) == {1628969, 1628973}
    assert ctx.records_processed == 2

    cameo = stored[1628969]
    assert cameo["min"] == 0, "whole minutes, truncated like every other row"
    assert (cameo["pts"], cameo["fg3m"], cameo["fgm"], cameo["fga"]) == (3, 1, 1, 1)
    assert cameo["fpts"] == 5  # 3 pts + 1 three + (2*1 - 1)
    assert stored[1628973]["min"] == 34


@pytest.mark.unit
def test_settled_stores_a_sub_minute_appearance_with_an_empty_line(settled_rows) -> None:
    """A streak-keeping cameo records nothing, and is still a game played."""
    stored, _ = settled_rows([_game_log(1628969, "Mikal Bridges", 0.05)])

    assert stored[1628969]["min"] == 0
    assert stored[1628969]["fpts"] == 0


@pytest.mark.unit
@pytest.mark.parametrize("minutes", [None, float("nan"), "", 0.0, 0, "0:00"])
def test_settled_stores_a_game_log_row_with_no_time_on_the_clock(settled_rows, minutes) -> None:
    """DeAndre Jordan, NOP @ POR 2026-11-29: on for a dead ball, a game played to the NBA.

    The night fetched 208 rows and stored 207, and his season stood one game
    ahead of his log. The log has no rows for players who sat, so there is no
    one a row like this could be instead.
    """
    stored, ctx = settled_rows(
        [
            _game_log(201599, "DeAndre Jordan", minutes),
            _game_log(1628973, "Jalen Brunson", 34.2, PTS=30),
        ]
    )

    assert set(stored) == {201599, 1628973}
    assert ctx.records_processed == 2
    assert (stored[201599]["min"], stored[201599]["pts"], stored[201599]["fpts"]) == (0, 0, 0)


# ---------------------------------------------------------------------------
# Live: BoxScore -> nba.live_player_stats
# ---------------------------------------------------------------------------


def _live_player(
    person_id: int,
    name: str,
    minutes: str,
    minutes_calculated: str,
    status: str = "ACTIVE",
    **stats,
) -> dict:
    """One live BoxScore player. `minutes` keeps the seconds; `minutesCalculated` does not."""
    first, family = name.split(" ", 1)
    return {
        "status": status,
        "personId": person_id,
        "firstName": first,
        "familyName": family,
        "played": "1" if minutes != "PT00M00.00S" else "0",
        "statistics": {"minutes": minutes, "minutesCalculated": minutes_calculated, **stats},
    }


class _NoRows:
    """Stands in for a DELETE query: accepts the filter, removes nothing."""

    def where(self, *_):
        return self

    def execute(self):
        return 0


@pytest.fixture
def live_rows(monkeypatch):
    """Run LiveGameStatsPipeline over one game's players; return the rows it stored, by player."""
    stored: dict[int, dict] = {}

    monkeypatch.setattr(LivePlayerStats, "delete", classmethod(lambda cls: _NoRows()))
    monkeypatch.setattr(LiveGameScoreSnapshot, "delete", classmethod(lambda cls: _NoRows()))
    # Nothing stored yet, so no game is skipped as already final.
    monkeypatch.setattr(
        live_game_stats,
        "stored_final_games",
        lambda _d, settle_minutes=None: StoredFinalGames(frozenset(), frozenset(), False),
    )

    # A game's write, captured: its lines by player, and the game as they were stored under.
    states: list[dict] = []

    def store_game(game_id, game_date, state, lines, run_id) -> int:
        states.append(dict(state))
        for line in lines:
            stored[line["player_id"]] = line
        return len(lines)

    monkeypatch.setattr(live_game_stats, "store_game", store_game)
    # A final's lines into the game log, captured: (game_id, lines) per final.
    finals: list[tuple[str, list]] = []
    monkeypatch.setattr(
        live_game_stats,
        "store_final_lines",
        lambda game_id, game_date, lines, teams, run_id: finals.append((game_id, list(lines))) or len(lines),
    )
    # The availability hand-off, captured: (game_date, [(game_id, box score, tipped)]) per run.
    handed: list[tuple[date, list]] = []
    monkeypatch.setattr(
        live_game_stats,
        "record_boxscore",
        lambda game_date, boxes, **kw: handed.append((game_date, boxes)) or WriteResult(),
    )

    def run(
        home: list[dict], away: list[dict] | None = None, game_status: int = 2, **box
    ) -> tuple[dict[int, dict], PipelineContext]:
        pipeline = LiveGameStatsPipeline()
        pipeline.nba_extractor.get_scoreboard_games = lambda _d: [
            {"game_id": GAME_ID, "game_status": game_status, "period": 4, "game_clock": "PT00M40.00S"}
        ]
        pipeline.nba_extractor.get_live_box_score = lambda _id: {
            "homeTeam": {"players": home},
            "awayTeam": {"players": away or []},
            **box,
        }
        ctx = PipelineContext("live_game_stats", nba_date=GAME_DATE)
        pipeline.execute(ctx)
        return stored, ctx

    run.handed = handed
    run.states = states
    run.finals = finals
    return run


@pytest.mark.unit
def test_live_stores_a_forty_second_appearance_with_its_stats(live_rows) -> None:
    stored, ctx = live_rows(
        home=[
            _live_player(
                1628969, "Mikal Bridges", "PT00M40.00S", "PT00M",
                points=3, fieldGoalsMade=1, fieldGoalsAttempted=1,
                threePointersMade=1, threePointersAttempted=1,
            ),
            _live_player(1628973, "Jalen Brunson", "PT25M01.00S", "PT25M", points=21, assists=8),
        ]
    )

    assert set(stored) == {1628969, 1628973}
    assert ctx.records_processed == 2

    cameo = stored[1628969]
    assert cameo["min"] == 0, "whole minutes, truncated like every other row"
    assert (cameo["pts"], cameo["fg3m"], cameo["fgm"], cameo["fga"]) == (3, 1, 1, 1)
    assert cameo["fpts"] == 5  # the same line scores the same live and settled
    assert stored[1628973]["min"] == 25


@pytest.mark.unit
def test_a_final_puts_a_dead_ball_appearance_into_the_game_log(live_rows) -> None:
    """On for a dead ball: the box score says he played, with no time on the clock. The game log
    counts his game, so the final's lines for it do too; the live table keeps to the clock."""
    dead_ball = {**_live_player(201599, "DeAndre Jordan", "PT00M00.00S", "PT00M"), "played": "1"}
    stored, _ = live_rows(
        home=[dead_ball, _live_player(1641705, "Victor Wembanyama", "PT33M10.00S", "PT33M", points=27)],
        game_status=3,
    )

    assert set(stored) == {1641705}
    [(game_id, lines)] = live_rows.finals
    assert game_id == GAME_ID
    by_player = {line["player_id"]: line for line in lines}
    assert set(by_player) == {201599, 1641705}
    assert (by_player[201599]["min"], by_player[201599]["fpts"]) == (0, 0)


@pytest.mark.unit
def test_live_still_skips_players_who_have_not_played(live_rows) -> None:
    stored, ctx = live_rows(
        home=[
            # Dressed, never checked in: ACTIVE with no time on the clock.
            _live_player(1, "Bench Warmer", "PT00M00.00S", "PT00M"),
            # Not dressed.
            _live_player(2, "Street Clothes", "PT00M00.00S", "PT00M", status="INACTIVE"),
            _live_player(1628973, "Jalen Brunson", "PT25M01.00S", "PT25M", points=21),
        ],
        away=[
            # No statistics block at all.
            {"status": "ACTIVE", "personId": 3, "firstName": "No", "familyName": "Line"},
        ],
    )

    assert set(stored) == {1628973}
    assert ctx.records_processed == 1


@pytest.mark.unit
def test_live_reads_every_game_when_the_stored_finals_cannot_be_read(live_rows, monkeypatch) -> None:
    """Skipping settled games is a saving, never a reason to skip a live one."""

    def broken(_d, settle_minutes=None):
        raise RuntimeError("canceling statement due to statement timeout")

    monkeypatch.setattr(live_game_stats, "stored_final_games", broken)
    # Final on the scoreboard, so the stored finals are asked for (and fail).
    stored, ctx = live_rows(
        home=[_live_player(1628973, "Jalen Brunson", "PT25M01.00S", "PT25M", points=21)],
        game_status=3,
    )

    assert set(stored) == {1628973}
    assert ctx.records_skipped == 0


@pytest.mark.unit
@pytest.mark.parametrize(("game_status", "reads"), [(1, 0), (2, 0), (3, 1)])
def test_live_reads_the_stored_finals_only_once_a_game_is_final(
    live_rows, monkeypatch, game_status, reads
) -> None:
    """Only a game final on the scoreboard can be skipped, so until then the query is not run.

    It costs about 11 ms in prod and the first hours of every night have no
    final game.
    """
    calls = []

    def recorded(game_date, settle_minutes=None):
        calls.append(game_date)
        return StoredFinalGames(frozenset(), frozenset(), False)

    monkeypatch.setattr(live_game_stats, "stored_final_games", recorded)
    stored, _ = live_rows(
        home=[_live_player(1628973, "Jalen Brunson", "PT25M01.00S", "PT25M", points=21)],
        game_status=game_status,
    )

    assert len(calls) == reads
    assert set(stored) == {1628973}


@pytest.mark.unit
def test_live_falls_back_to_whole_minutes_when_the_clock_field_is_missing(live_rows) -> None:
    """Without `minutes` only `minutesCalculated` is left: whole minutes still count."""
    player = _live_player(1628973, "Jalen Brunson", "PT25M01.00S", "PT25M", points=21)
    del player["statistics"]["minutes"]

    stored, _ = live_rows(home=[player])

    assert stored[1628973]["min"] == 25


@pytest.mark.unit
def test_live_minutes_come_from_the_clock_field_that_decides_the_row(live_rows) -> None:
    """2026-10-20: all 68 live rows were stored with `min` 0 while the game log
    had the minutes (Paul George, 30). `minutes` decided each row was a player
    who played; the row's minutes now come from it too, not `minutesCalculated`."""
    george = _live_player(202331, "Paul George", "PT30M12.00S", "PT30M", points=38)
    del george["statistics"]["minutesCalculated"]
    cameo = _live_player(1628969, "Mikal Bridges", "PT00M40.00S", "PT00M", points=3)

    stored, _ = live_rows(home=[george, cameo])

    assert stored[202331]["min"] == 30
    assert stored[1628969]["min"] == 0


# ---------------------------------------------------------------------------
# The availability hand-off: who sat out, and why
# ---------------------------------------------------------------------------


def _inactive(person_id: int, name: str) -> dict:
    return {
        **_live_player(person_id, name, "PT00M00.00S", "PT00M", status="INACTIVE"),
        "notPlayingReason": "INACTIVE_INJURY",
        "notPlayingDescription": "Left Knee; Soreness",
    }


@pytest.mark.unit
@pytest.mark.parametrize(("game_status", "tipped"), [(1, False), (2, True), (3, True)])
def test_live_hands_each_box_score_to_the_availability_log(live_rows, game_status, tipped) -> None:
    """The inactive players the rows skip reach nba.availability_reports, with whether the game has tipped."""
    stored, _ = live_rows(
        home=[_inactive(2, "Street Clothes"), _live_player(1628973, "Jalen Brunson", "PT25M01.00S", "PT25M")],
        game_status=game_status,
    )

    ((game_date, boxes),) = live_rows.handed
    ((game_id, game, was_tipped),) = boxes
    assert (game_date, game_id, was_tipped) == (GAME_DATE, GAME_ID, tipped)
    assert [p["personId"] for p in game["homeTeam"]["players"]] == [2, 1628973]
    assert 2 not in stored


@pytest.mark.unit
def test_a_game_the_box_score_says_has_tipped_is_handed_over_as_tipped(live_rows) -> None:
    """The scoreboard file is up to ten minutes behind: at the tip it still says "scheduled"."""
    live_rows(
        home=[_live_player(1628973, "Jalen Brunson", "PT02M10.00S", "PT02M", points=4)],
        game_status=1,
        gameStatus=2,
    )

    ((_, ((_, _, was_tipped),)),) = live_rows.handed
    assert was_tipped


@pytest.mark.unit
def test_a_failed_hand_off_costs_the_capture_not_the_rows(live_rows, monkeypatch) -> None:
    def broken(*_args, **_kwargs):
        raise RuntimeError("deadlock detected")

    monkeypatch.setattr(live_game_stats, "record_boxscore", broken)
    stored, ctx = live_rows(home=[_live_player(1628973, "Jalen Brunson", "PT25M01.00S", "PT25M", points=21)])

    assert set(stored) == {1628973}
    assert ctx.failure_reasons == {"availability_capture_failed": 1}
