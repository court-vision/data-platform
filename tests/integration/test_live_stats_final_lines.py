"""
The live-stats run writing a final game's lines into the game log (pipelines/live_game_stats.py,
`store_final_lines`), so the pricing engine prices a game as played the moment it ends instead of
the next morning.

What must hold: a final box score lands once under the live run, with one box_scores.stored event
(gofer reruns the engine on it); a re-read that changes nothing writes and records nothing; a
line the night's batch stored is never written over; and the morning build still waits for the
batch (`live_written_games`, `games_missing`), because its boards build on the NBA's game log.

These run the real pipeline against Postgres, one poll at a time under freeze_time, with the NBA
extractor faked.
"""

from __future__ import annotations

from datetime import date, time

import pytest
from freezegun import freeze_time

from db.base import db
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.players import Player
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines.live_game_stats import FINAL_LINES_EVENT, LiveGameStatsPipeline
from pipelines.live_projection import games_missing
from schemas.common import ApiStatus
from services.live_projection_inputs import LiveInputs, box_lines, live_written_games

pytestmark = pytest.mark.integration

SEASON = "2026-27"
GAME_DATE = date(2026, 12, 11)
SPURS_SUNS = "0022600371"
WEMBY, FOX, BOOKER = 1641705, 1628368, 1626164


def _player(person_id: int, points: int, seconds: int = 1800) -> dict:
    return {
        "status": "ACTIVE",
        "personId": person_id,
        "firstName": "P",
        "familyName": str(person_id),
        "statistics": {"minutes": f"PT{seconds // 60:02d}M{seconds % 60:02d}.00S", "points": points,
                       "reboundsTotal": 10, "assists": 3, "blocks": 4},
    }


class Night:
    """One game as the pipeline sees it, poll by poll."""

    def __init__(self):
        self.status = 2
        self.home = [_player(WEMBY, 20), _player(FOX, 12)]
        self.away = [_player(BOOKER, 25)]

    def poll(self, at: str):
        pipeline = LiveGameStatsPipeline()
        pipeline.nba_extractor.get_scoreboard_games = lambda _d: [{
            "game_id": SPURS_SUNS, "game_status": self.status, "period": 4, "game_clock": "",
            "home_team": "SAS", "away_team": "PHX", "home_score": 110, "away_score": 104,
        }]
        pipeline.nba_extractor.get_live_box_score = lambda _gid: {
            "gameStatus": self.status,
            "homeTeam": {"teamTricode": "SAS", "players": self.home},
            "awayTeam": {"teamTricode": "PHX", "players": self.away},
        }
        with freeze_time(at):
            return pipeline._run_sync(nba_date=GAME_DATE)


@pytest.fixture
def emit_event(integration_db):
    """ops.emit_event as the backend's migration 0066 leaves it, or, on a database those migrations
    never ran on, a stand-in with its signature (as in test_availability_writes.py)."""
    (real,), = db.execute_sql("SELECT to_regprocedure('ops.emit_event(text,jsonb)') IS NOT NULL").fetchall()
    if real:
        (last,), = db.execute_sql("SELECT COALESCE(max(id), 0) FROM ops.events").fetchall()
        yield last
        db.execute_sql("DELETE FROM ops.events WHERE id > %s AND kind = %s", (last, FINAL_LINES_EVENT))
        return
    (had_schema,), = db.execute_sql("SELECT to_regnamespace('ops') IS NOT NULL").fetchall()
    db.execute_sql("""
        CREATE SCHEMA IF NOT EXISTS ops;
        CREATE TABLE ops.events (
            id bigserial PRIMARY KEY, kind text NOT NULL, keys jsonb NOT NULL, at timestamptz DEFAULT now());
        CREATE FUNCTION ops.emit_event(p_kind text, p_keys jsonb) RETURNS bigint
        LANGUAGE sql AS $$ INSERT INTO ops.events (kind, keys) VALUES (p_kind, p_keys) RETURNING id $$;
    """)
    yield 0
    if had_schema:
        db.execute_sql("DROP FUNCTION ops.emit_event(text, jsonb); DROP TABLE ops.events")
    else:
        db.execute_sql("DROP SCHEMA ops CASCADE")


@pytest.fixture
def game(integration_db, emit_event):
    Game.create(game_id=SPURS_SUNS, game_date=GAME_DATE, season=SEASON, home_team="SAS", away_team="PHX",
                start_time_et=time(19, 0))
    for pid in (WEMBY, FOX, BOOKER):
        Player.create(id=pid, name=f"P {pid}", name_normalized=f"p {pid}")
    return emit_event


def _events(since: int) -> list[dict]:
    return [keys for (keys,) in db.execute_sql(
        "SELECT keys FROM ops.events WHERE id > %s AND kind = %s ORDER BY id", (since, FINAL_LINES_EVENT)).fetchall()]


def _lines() -> dict[int, tuple]:
    return {pid: (team, pts, minutes, name) for pid, team, pts, minutes, name in db.execute_sql(
        "SELECT s.player_id, s.team_id, s.pts, s.min, r.pipeline_name FROM nba.player_game_stats s "
        "LEFT JOIN nba.pipeline_runs r ON r.id = s.pipeline_run_id WHERE s.game_id = %s", (SPURS_SUNS,)).fetchall()}


def _batch_line(pid: int, team: str, points: int) -> None:
    run = PipelineRun.start_run("player_game_stats")
    PlayerGameStats.upsert_game_stats(player_id=pid, game_date=GAME_DATE, stats={"pts": points, "min": 31},
                                      team_id=team, pipeline_run_id=run.id, game_id=SPURS_SUNS)


def _inputs() -> LiveInputs:
    """The next morning's inputs as far as `games_missing` reads them."""
    morning = date(2026, 12, 12)
    return LiveInputs(season=SEASON, as_of=morning, lines=box_lines(SEASON, morning), ahead={}, priors={},
                      prior_source=None, prior_as_of=None, teams={}, ages={},
                      early=live_written_games(SEASON, GAME_DATE))


def test_a_final_box_score_goes_into_the_game_log_once_with_one_event(game):
    night = Night()
    assert night.poll("2026-12-12T03:30:00").status == ApiStatus.SUCCESS
    assert _lines() == {} and _events(game) == []           # live: nothing in the game log

    night.status = 3
    assert night.poll("2026-12-12T04:15:00").status == ApiStatus.SUCCESS
    assert _lines() == {WEMBY: ("SAS", 20, 30, "live_game_stats"), FOX: ("SAS", 12, 30, "live_game_stats"),
                        BOOKER: ("PHX", 25, 30, "live_game_stats")}
    assert _events(game) == [{"games": [SPURS_SUNS], "dates": ["2026-12-11"], "teams": ["PHX", "SAS"],
                              "players": sorted([WEMBY, FOX, BOOKER])}]

    # read again before it settles: the same box score writes and records nothing
    night.poll("2026-12-12T04:15:15")
    assert len(_events(game)) == 1

    # a stat corrected after the buzzer: only his line moves, under one more event
    night.home[0] = _player(WEMBY, 22)
    night.poll("2026-12-12T04:16:00")
    assert _lines()[WEMBY][:2] == ("SAS", 22)
    assert _events(game)[1] == {"games": [SPURS_SUNS], "dates": ["2026-12-11"], "teams": ["SAS"],
                                "players": [WEMBY]}


def test_a_line_the_batch_stored_is_left_as_it_is(game):
    _batch_line(WEMBY, "SAS", 21)
    night = Night()
    night.status = 3
    night.poll("2026-12-12T04:15:00")

    assert _lines()[WEMBY] == ("SAS", 21, 31, "player_game_stats")
    assert _lines()[FOX][3] == "live_game_stats"
    assert _events(game)[0]["players"] == sorted([FOX, BOOKER])


def test_a_batch_line_stored_before_its_game_was_known_is_left_as_it_is(game):
    # the batch wrote his line keyed by date (nba.games did not have the game yet)
    run = PipelineRun.start_run("player_game_stats")
    PlayerGameStats.create(player=WEMBY, team="SAS", game=None, game_date=GAME_DATE, pts=24, min=33, fpts=40,
                           reb=0, ast=0, stl=0, blk=0, tov=0, fgm=0, fga=0, fg3m=0, fg3a=0, ftm=0, fta=0,
                           pipeline_run_id=run.id)
    night = Night()
    night.status = 3
    night.poll("2026-12-12T04:15:00")

    assert WEMBY not in _lines()
    (pts, game_id), = db.execute_sql(
        "SELECT pts, game_id FROM nba.player_game_stats WHERE player_id = %s", (WEMBY,)).fetchall()
    assert (pts, game_id) == (24, None)
    assert _events(game)[0]["players"] == sorted([FOX, BOOKER])


def test_the_morning_build_still_waits_for_the_batch(game):
    night = Night()
    night.status = 3
    night.poll("2026-12-12T04:15:00")
    assert live_written_games(SEASON, GAME_DATE) == {SPURS_SUNS}

    assert games_missing(_inputs(), GAME_DATE) == [SPURS_SUNS]

    # the batch stores the NBA's log over every line: the game is in
    for pid, team in ((WEMBY, "SAS"), (FOX, "SAS"), (BOOKER, "PHX")):
        _batch_line(pid, team, 20)
    assert live_written_games(SEASON, GAME_DATE) == frozenset()
    assert games_missing(_inputs(), GAME_DATE) == []


def test_a_game_nba_games_does_not_have_is_left_to_the_batch(integration_db, emit_event):
    for pid in (WEMBY, FOX, BOOKER):
        Player.create(id=pid, name=f"P {pid}", name_normalized=f"p {pid}")
    night = Night()
    night.status = 3
    assert night.poll("2026-12-12T04:15:00").status == ApiStatus.SUCCESS
    assert _lines() == {} and _events(emit_event) == []
