"""A game line the NBA's game log and its season totals disagree about is settled from the box score.

The tables as they stood for Ty Jerome on 2026-12-08, moved to a batch night of
2026-12-03: his game log has 2 turnovers against the Lakers on 2026-11-29, his
season totals have counted 3 since that night, and both tables agree with
their own source, so neither nightly comparison has anything to correct. The
season stats' batch run ends by asking the game's box score
(pipelines/box_score_settlement.py; the rules on their own are
tests/unit/test_box_score_settlement.py).
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

from db.base import db
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.player_season_stats import PlayerSeasonStats
from cv_core.db.models.nba.players import Player
from pipelines.box_score_settlement import BoxScores, espn_box_score, nba_box_score
from pipelines.extractors.espn_box_score import ESPNBoxScoreExtractor, parse_espn_box_score
from pipelines.player_game_stats import PlayerGameStatsPipeline
from pipelines.player_season_stats import PlayerSeasonStatsPipeline
from pipelines.transformers import calculate_fantasy_points
from schemas.common import ApiStatus
from services.consistency_checks import build_consistency_checks

pytestmark = pytest.mark.integration

# The pipeline's own, before tests/conftest.py takes the box scores away.
REAL_BOX_SCORES = PlayerSeasonStatsPipeline._box_scores

FIXTURES = Path(__file__).parent.parent / "fixtures"
SEASON = "2026-27"
NIGHT = date(2026, 12, 3)
JEROME, JEROME_ON_ESPN = 1629660, 4065733
STATS = ("pts", "reb", "ast", "stl", "blk", "tov", "fgm", "fga", "fg3m", "fg3a", "ftm", "fta")

# (game, night, home, away, his line as the game log has it)
GAMES = [
    ("0022600260", date(2026, 11, 24), "MEM", "DEN", dict(pts=9, reb=2, ast=5, tov=1, fgm=3, fga=9, fg3m=1, fg3a=4, ftm=2, fta=2)),
    ("0022600286", date(2026, 11, 27), "SAC", "MEM", dict(pts=14, reb=4, ast=6, tov=1, fgm=5, fga=11, fg3m=2, fg3a=5, ftm=2, fta=3)),
    ("0022600302", date(2026, 11, 29), "MEM", "LAL", dict(pts=11, reb=3, ast=4, tov=2, fgm=4, fga=15, fg3m=1, fg3a=7, ftm=2, fta=2)),
    ("0022600318", date(2026, 12, 1), "DAL", "MEM", dict(pts=17, reb=1, ast=8, stl=2, fgm=6, fga=12, fg3m=3, fg3a=6, ftm=2, fta=2)),
]
LAL_MEM, NOV_29 = GAMES[2][0], GAMES[2][1]
# The turnover the season totals have counted since that night.
IN_THE_TOTALS = {NOV_29: {"tov": 1}}
# Long enough ago that both nightly comparisons have had their turn with every line.
STORED_AT = datetime.utcnow() - timedelta(days=2, hours=1)


def _stats(line: dict) -> dict:
    return {**dict.fromkeys(STATS, 0), **line}


def _totals(through: date) -> dict:
    """His season totals as the leaders feed has them after the games up to `through`."""
    totals = dict.fromkeys(STATS, 0)
    for _, night, _, _, line in GAMES:
        if night <= through:
            for stat, value in _stats(line).items():
                totals[stat] += value + IN_THE_TOTALS.get(night, {}).get(stat, 0)
    return totals


def _feed(**moved) -> dict:
    """The leaders feed's row for him tonight: four games, no new one."""
    totals = {stat: value + moved.get(stat, 0) for stat, value in _totals(NIGHT).items()}
    return {
        "PLAYER_ID": JEROME, "PLAYER": "Ty Jerome", "TEAM": "MEM", "GP": len(GAMES), "MIN": 104,
        **{stat.upper(): value for stat, value in totals.items()},
    }


def _line(game_id: str = LAL_MEM) -> PlayerGameStats:
    return PlayerGameStats.get((PlayerGameStats.player == JEROME) & (PlayerGameStats.game == game_id))


def _at_rest(game_id: str = LAL_MEM) -> None:
    """As if the line had last been written two nights ago."""
    (
        PlayerGameStats.update(updated_at=STORED_AT)
        .where((PlayerGameStats.player == JEROME) & (PlayerGameStats.game == game_id))
        .execute()
    )


@pytest.fixture
def jerome(integration_db):
    """Four games, each with its line and the season row written that night."""
    Player.upsert_player(player_id=JEROME, name="Ty Jerome", espn_id=JEROME_ON_ESPN)
    for played, (game_id, night, home, away, line) in enumerate(GAMES, start=1):
        Game.create(game_id=game_id, game_date=night, season=SEASON, home_team=home, away_team=away, status="final")
        stats = _stats(line)
        PlayerGameStats.upsert_game_stats(
            player_id=JEROME, game_date=night, team_id="MEM", game_id=game_id,
            stats={**stats, "min": 26, "fpts": calculate_fantasy_points(stats)},
        )
        totals = _totals(night)
        PlayerSeasonStats.upsert_season_stats(
            player_id=JEROME, as_of_date=night, season=SEASON, team_id="MEM",
            stats={**totals, "gp": played, "min": 26 * played, "fpts": calculate_fantasy_points(totals), "rost_pct": 40.0},
        )
    PlayerGameStats.update(created_at=STORED_AT, updated_at=STORED_AT).execute()


def _box(game_id: str, **over) -> dict:
    """{player: line} for one of his games: the stored line, with what this box score has differently."""
    line = next(line for id, _, _, _, line in GAMES if id == game_id)
    return {JEROME: {**_stats(line), **over}}


def _run(sources: dict[str, dict], feed: dict | None = None, run: dict | None = None):
    """The season stats run of NIGHT's batch. `sources` is {name: {game id: box score}}, asked in that order.

    Returns (result, {name: the games it was asked for}).
    """
    asked: dict[str, list[str]] = {name: [] for name in sources}

    def reader(name):
        def read(game_id):
            asked[name].append(game_id)
            return sources[name].get(game_id)
        return read

    pipeline = PlayerSeasonStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {}
    pipeline.nba_extractor.get_league_leaders = lambda *_: [feed or _feed()]
    pipeline._box_scores = lambda ctx: [BoxScores(name, reader(name), ctx.log) for name in sources]
    return pipeline._run_sync(**({"nba_date": NIGHT} if run is None else run)), asked


def _named_by_the_quality_check() -> list[tuple]:
    check = next(
        check for check in build_consistency_checks(through=NIGHT)
        if check.name == "player_season_stats_totals_keep_pace_with_game_log"
    )
    return db.execute_sql(check.sample_sql).fetchall()


def test_the_line_takes_the_box_scores_turnover_and_the_quality_check_goes_quiet(jerome):
    assert len(_named_by_the_quality_check()) == 1, "the week the Quality page named him"
    before = _line()

    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})

    assert result.status == ApiStatus.SUCCESS and not result.partial
    assert result.records_processed == 1, "no new game, no season row rewritten: the one line"
    assert asked == {"nba": [LAL_MEM]}, "the game the total moved for, and no other"

    line = _line()
    assert line.tov == 3 and line.game_log_says == {"tov": 2}
    assert line.fpts == calculate_fantasy_points({stat: getattr(line, stat) for stat in STATS}) != before.fpts
    assert line.updated_at > before.updated_at and line.pipeline_run_id is not None
    assert (line.pts, line.ast, line.min, line.game_date, line.season) == (11, 4, 26, NOV_29, SEASON)
    assert _named_by_the_quality_check() == []

    # The next night there is nothing left to ask about.
    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})
    assert result.records_processed == 0 and asked == {"nba": []}


def test_espn_is_asked_when_the_nbas_own_box_score_has_the_logs_number(jerome):
    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM)}, "espn": {LAL_MEM: _box(LAL_MEM, tov=3)}})

    assert result.records_processed == 1 and asked == {"nba": [LAL_MEM], "espn": [LAL_MEM]}
    assert (_line().tov, _line().game_log_says) == (3, {"tov": 2})


def test_a_gap_no_box_score_accounts_for_is_left_and_asked_about_again(jerome):
    result, asked = _run({"nba": {}, "espn": {LAL_MEM: _box(LAL_MEM)}})

    assert result.status == ApiStatus.SUCCESS and not result.partial
    assert result.records_processed == 0 and asked == {"nba": [LAL_MEM], "espn": [LAL_MEM]}
    assert (_line().tov, _line().game_log_says) == (2, None)

    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})
    assert result.records_processed == 1 and _line().tov == 3


def test_a_line_written_since_the_night_before_last_is_left_to_the_nightly_comparisons(jerome):
    """One feed a day ahead of the other is the usual gap, and it closes on its own."""
    PlayerGameStats.update(updated_at=datetime.utcnow() - timedelta(hours=30)).where(
        PlayerGameStats.id == _line().id
    ).execute()

    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})

    assert result.records_processed == 0 and asked == {"nba": []} and _line().tov == 2


def test_a_backfill_does_not_ask(jerome):
    """Only the nightly batch, as with the season rows it rewrites (`_follow_corrections`)."""
    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}}, run={"date_override": NIGHT})
    assert result.status == ApiStatus.SUCCESS and asked == {"nba": []} and _line().tov == 2


TONIGHT = "0022600345"


def _nightly_log_comparison(**log_has) -> int:
    """The game stats run of NIGHT's batch, the log having his Lakers game as stored but for `log_has`.

    Returns how many earlier lines it stored again.
    """
    game_id, night, _, _, line = GAMES[2]

    def row(game_id, night, player_id, name, team, stats) -> dict:
        return {
            "GAME_ID": game_id, "GAME_DATE": f"{night.isoformat()}T00:00:00", "PLAYER_ID": player_id,
            "PLAYER_NAME": name, "TEAM_ABBREVIATION": team, "MIN": 26.0,
            **{stat.upper(): value for stat, value in stats.items()},
        }

    if not Game.select().where(Game.game_id == TONIGHT).exists():
        Game.create(game_id=TONIGHT, game_date=NIGHT, season=SEASON, home_team="PHX", away_team="DEN", status="final")
    tonight = row(TONIGHT, NIGHT, 1626164, "Devin Booker", "PHX", _stats(dict(pts=27, fgm=10, fga=19, ftm=7, fta=8)))
    in_the_log = row(game_id, night, JEROME, "Ty Jerome", "MEM", {**_stats(line), **log_has})

    pipeline = PlayerGameStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {}
    pipeline.nba_extractor.get_game_logs = lambda *_: pd.DataFrame([tonight])
    pipeline.nba_extractor.get_game_logs_between = lambda season, start, end, timeout=None: pd.DataFrame(
        [in_the_log] if start <= night <= end else []
    )
    result = pipeline._run_sync(nba_date=NIGHT)
    assert result.status == ApiStatus.SUCCESS and not result.partial
    return result.records_processed - 1


def test_the_nightly_log_comparison_leaves_the_box_scores_number_alone(jerome):
    """The log goes on saying 2. What else it changes on the line is still taken."""
    _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})
    settled_at = _line().updated_at

    assert _nightly_log_comparison() == 0
    assert (_line().tov, _line().game_log_says, _line().updated_at) == (3, {"tov": 2}, settled_at)

    # An assist added in the log: taken, with the turnover and its note as they were.
    assert _nightly_log_comparison(ast=5) == 1
    line = _line()
    assert (line.ast, line.tov, line.game_log_says) == (5, 3, {"tov": 2})
    assert line.fpts == calculate_fantasy_points({stat: getattr(line, stat) for stat in STATS})

    # The log comes round to the box score: the line is the log's throughout again.
    assert _nightly_log_comparison(ast=5, tov=3) == 1
    assert (_line().tov, _line().game_log_says) == (3, None)
    assert _nightly_log_comparison(ast=5, tov=3) == 0


def test_the_line_follows_the_log_again_once_the_log_says_another_number(jerome):
    _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})

    assert _nightly_log_comparison(tov=4) == 1
    assert (_line().tov, _line().game_log_says) == (4, None)


def test_a_night_read_again_is_the_logs_line_with_no_note(jerome):
    """A backfill of the night writes the log's line whole. The pass settles it again once it has stood."""
    _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})
    game_id, night, _, _, line = GAMES[2]

    pipeline = PlayerGameStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {}
    pipeline.nba_extractor.get_game_logs = lambda *_: pd.DataFrame([{
        "GAME_ID": game_id, "GAME_DATE": f"{night.isoformat()}T00:00:00", "PLAYER_ID": JEROME,
        "PLAYER_NAME": "Ty Jerome", "TEAM_ABBREVIATION": "MEM", "MIN": 26.0,
        **{stat.upper(): value for stat, value in _stats(line).items()},
    }])
    assert pipeline._run_sync(date_override=night).status == ApiStatus.SUCCESS
    assert (_line().tov, _line().game_log_says) == (2, None)

    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})
    assert asked == {"nba": []} and _line().tov == 2, "written today: not yet"
    _at_rest()
    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})
    assert (_line().tov, _line().game_log_says) == (3, {"tov": 2})


def test_the_line_goes_back_to_the_log_when_the_totals_take_the_turnover_back(jerome):
    _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})
    _at_rest()
    settled = _line()

    # The leaders feed now has the log's count. His newest row follows it, then his line does.
    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}}, feed=_feed(tov=-1))

    assert result.status == ApiStatus.SUCCESS and result.records_processed == 2
    assert asked == {"nba": []}, "no box score is needed to go back to the log"
    line = _line()
    assert (line.tov, line.game_log_says) == (2, None) and line.fpts != settled.fpts
    assert line.fpts == calculate_fantasy_points({stat: getattr(line, stat) for stat in STATS})
    assert _named_by_the_quality_check() == []


def test_a_fault_in_the_pass_costs_the_run_nothing_else(jerome, monkeypatch):
    def broken(*_args):
        raise RuntimeError("canceling statement due to statement timeout")

    monkeypatch.setattr("pipelines.player_season_stats.settle_from_box_scores", broken)

    result, _ = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}}, feed=_feed(tov=-1))

    assert result.status == ApiStatus.SUCCESS and result.partial
    assert "box_score_settlement_failed=1" in result.message
    assert result.records_processed == 1, "the season row still followed the feed"
    assert _line().tov == 2


def test_a_write_that_fails_leaves_every_line_as_it_was(jerome, monkeypatch):
    """The night's rewrites are stored together or not at all."""
    import pipelines.box_score_settlement as settlement

    real_store, stored = settlement.store, []

    def store_then_fail(rewrite, run_id, now):
        real_store(rewrite, run_id, now)
        stored.append(rewrite)
        raise RuntimeError("connection lost")

    monkeypatch.setattr(settlement, "store", store_then_fail)

    result, _ = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})

    assert stored and result.partial and "box_score_settlement_failed=1" in result.message
    assert (_line().tov, _line().game_log_says) == (2, None)


class _WrittenMeanwhile(dict):
    """A box score read while a run of the game stats by hand stores the line again: the log has the turnover now."""

    def get(self, game_id):
        line = _line(game_id)
        stats = {**{stat: getattr(line, stat) for stat in STATS}, "tov": 3}
        PlayerGameStats.upsert_game_stats(
            player_id=JEROME, game_date=line.game_date, team_id="MEM", game_id=game_id,
            stats={**stats, "min": line.min, "fpts": calculate_fantasy_points(stats), "game_log_says": None},
        )
        return super().get(game_id)


def test_a_line_written_while_its_box_score_was_read_is_not_stored_over(jerome):
    """The season run's lock does not keep a game stats run out, and the pass read the line before it."""
    result, asked = _run({"nba": _WrittenMeanwhile({LAL_MEM: _box(LAL_MEM, tov=3)})})

    assert result.status == ApiStatus.SUCCESS and not result.partial
    assert result.records_processed == 0 and asked == {"nba": [LAL_MEM]}
    line = _line()
    assert (line.tov, line.game_log_says) == (3, None), "the other run's line, with no note that the log says 2"
    assert line.fpts == calculate_fantasy_points({stat: getattr(line, stat) for stat in STATS})

    # The next night's books are read after that write, and have no gap.
    _at_rest()
    result, asked = _run({"nba": {LAL_MEM: _box(LAL_MEM, tov=3)}})
    assert result.records_processed == 0 and asked == {"nba": []}


# ---------------------------------------------------------------------------
# The two box scores as they are read
# ---------------------------------------------------------------------------


def _live_box_score(status: int = 3) -> dict:
    """Lakers at Grizzlies as the NBA's live box score file has a finished game, cut to two players."""
    def player(person_id, first, last, played: bool, **stats):
        numbers = {
            "points": 0, "reboundsTotal": 0, "assists": 0, "steals": 0, "blocks": 0, "turnovers": 0,
            "fieldGoalsMade": 0, "fieldGoalsAttempted": 0, "threePointersMade": 0,
            "threePointersAttempted": 0, "freeThrowsMade": 0, "freeThrowsAttempted": 0,
        }
        return {
            "personId": person_id, "firstName": first, "familyName": last, "status": "ACTIVE",
            "statistics": {
                **numbers, **stats,
                "minutes": "PT27M10.00S" if played else "PT00M00.00S",
                "minutesCalculated": "PT27M" if played else "PT00M",
            },
        }

    return {
        "gameId": LAL_MEM, "gameStatus": status,
        "homeTeam": {"teamTricode": "MEM", "players": [
            player(JEROME, "Ty", "Jerome", True, points=11, reboundsTotal=3, assists=4, turnovers=3,
                   fieldGoalsMade=4, fieldGoalsAttempted=15, threePointersMade=1, threePointersAttempted=7,
                   freeThrowsMade=2, freeThrowsAttempted=2),
            player(1630000, "Sat", "Out", False),
        ]},
        "awayTeam": {"teamTricode": "LAL", "players": []},
    }


class _LiveBoxScore:
    """nba_api's live BoxScore endpoint, answering with `game`."""

    game: dict = {}
    asked: list[tuple] = []

    def __init__(self, game_id, timeout=30, **_):
        type(self).asked.append((game_id, timeout))

    def get_dict(self) -> dict:
        return {"game": type(self).game}


@pytest.fixture
def live_box_score(monkeypatch):
    from nba_api.live.nba.endpoints import boxscore

    _LiveBoxScore.asked = []
    monkeypatch.setattr(boxscore, "BoxScore", _LiveBoxScore)
    return _LiveBoxScore


def test_the_nbas_box_score_is_each_player_who_played_once_the_game_is_final(integration_db, live_box_score):
    from pipelines.extractors import NBAApiExtractor

    live_box_score.game = _live_box_score()
    assert nba_box_score(NBAApiExtractor(), LAL_MEM) == {JEROME: {
        "pts": 11, "reb": 3, "ast": 4, "stl": 0, "blk": 0, "tov": 3,
        "fgm": 4, "fga": 15, "fg3m": 1, "fg3a": 7, "ftm": 2, "fta": 2,
    }}
    assert live_box_score.asked == [(LAL_MEM, 10)], "one request, ten seconds"

    # A file that does not say final is not a box score to judge a line by.
    live_box_score.game = _live_box_score(status=2)
    assert nba_box_score(NBAApiExtractor(), LAL_MEM) is None
    live_box_score.game = {}
    assert nba_box_score(NBAApiExtractor(), LAL_MEM) is None


def test_espns_box_score_is_found_by_the_games_teams_and_read_under_nba_ids(jerome):
    summary = json.loads((FIXTURES / "espn_summary_2026-11-29_lal_mem.json").read_text())
    asked = []

    class Espn:
        def box_score(self, game_date, teams, timeout):
            asked.append((game_date, teams, timeout))
            return parse_espn_box_score(summary)

    box = espn_box_score(Espn(), LAL_MEM)

    assert asked == [(NOV_29, {"MEM", "LAL"}, 10)]
    # Only the players nba.players knows ESPN's id for: here, him.
    assert box == {JEROME: {
        "pts": 11, "reb": 3, "ast": 4, "stl": 0, "blk": 0, "tov": 3,
        "fgm": 4, "fga": 15, "fg3m": 1, "fg3a": 7, "ftm": 2, "fta": 2,
    }}
    assert espn_box_score(Espn(), "0022699999") is None, "a game the schedule does not have"


def test_the_pipelines_own_box_scores_are_the_nbas_then_espns(jerome, live_box_score, monkeypatch):
    """End to end with both real readers: the NBA's file has the log's 2, ESPN's summary has 3."""
    summary = json.loads((FIXTURES / "espn_summary_2026-11-29_lal_mem.json").read_text())
    scoreboard = json.loads((FIXTURES / "espn_scoreboard_2026-11-29.json").read_text())
    requested = []

    def get(self, url, params, timeout):
        requested.append(params)
        return scoreboard if "dates" in params else summary

    monkeypatch.setattr(ESPNBoxScoreExtractor, "_get", get)
    game = _live_box_score()
    game["homeTeam"]["players"][0]["statistics"]["turnovers"] = 2
    live_box_score.game = game

    pipeline = PlayerSeasonStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {}
    pipeline.nba_extractor.get_league_leaders = lambda *_: [_feed()]
    pipeline._box_scores = lambda ctx: REAL_BOX_SCORES(pipeline, ctx)
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.SUCCESS and result.records_processed == 1
    assert live_box_score.asked == [(LAL_MEM, 10)]
    assert requested == [{"dates": "20261129"}, {"event": "401910051"}]
    assert (_line().tov, _line().game_log_says) == (3, {"tov": 2})
