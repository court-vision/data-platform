from __future__ import annotations

from datetime import date, datetime, time, timedelta

import pytest

from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.player_rolling_stats import PlayerRollingStats
from cv_core.db.models.nba.player_season_stats import PlayerSeasonStats
from cv_core.db.models.nba.players import Player
from cv_core.db.models.nba.team_stats import TeamStats
from pipelines.player_rolling_stats import PlayerRollingStatsPipeline
from pipelines.player_season_stats import PlayerSeasonStatsPipeline, season_totals
from pipelines.team_stats import TeamStatsPipeline
from services.facts.transformers import calculate_fantasy_points
from schemas.common import ApiStatus


@pytest.mark.integration
def test_player_season_stats_filters_unchanged_gp(integration_db) -> None:
    target_date = date(2026, 2, 20)
    prev_date = target_date - timedelta(days=1)
    season = "2025-26"

    Player.upsert_player(player_id=1, name="Unchanged Player")
    Player.upsert_player(player_id=2, name="Changed Player")

    # Prior snapshots used for GP-delta detection.
    PlayerSeasonStats.upsert_season_stats(
        player_id=1,
        as_of_date=prev_date,
        season=season,
        team_id="BOS",
        stats={
            "gp": 10,
            "fpts": 200,
            "pts": 80,
            "reb": 30,
            "ast": 20,
            "stl": 5,
            "blk": 2,
            "tov": 12,
            "min": 280,
            "fgm": 30,
            "fga": 70,
            "fg3m": 10,
            "fg3a": 25,
            "ftm": 10,
            "fta": 12,
            "rost_pct": 40.0,
        },
    )
    PlayerSeasonStats.upsert_season_stats(
        player_id=2,
        as_of_date=prev_date,
        season=season,
        team_id="NYK",
        stats={
            "gp": 9,
            "fpts": 180,
            "pts": 70,
            "reb": 25,
            "ast": 22,
            "stl": 4,
            "blk": 1,
            "tov": 10,
            "min": 255,
            "fgm": 28,
            "fga": 65,
            "fg3m": 8,
            "fg3a": 21,
            "ftm": 6,
            "fta": 8,
            "rost_pct": 25.0,
        },
    )

    pipeline = PlayerSeasonStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {
        "unchanged player": {"rost_pct": 41.5},
        "changed player": {"rost_pct": 29.8},
    }
    pipeline.nba_extractor.get_league_leaders = lambda *_: [
        {
            "PLAYER_ID": 1,
            "PLAYER": "Unchanged Player",
            "TEAM": "BOS",
            "GP": 10,
            "PTS": 90,
            "REB": 33,
            "AST": 23,
            "STL": 6,
            "BLK": 3,
            "TOV": 14,
            "FGM": 32,
            "FGA": 74,
            "FG3M": 11,
            "FG3A": 28,
            "FTM": 12,
            "FTA": 14,
            "MIN": 300,
        },
        {
            "PLAYER_ID": 2,
            "PLAYER": "Changed Player",
            "TEAM": "NYK",
            "GP": 10,
            "PTS": 100,
            "REB": 50,
            "AST": 40,
            "STL": 10,
            "BLK": 5,
            "TOV": 20,
            "FGM": 35,
            "FGA": 80,
            "FG3M": 15,
            "FG3A": 35,
            "FTM": 20,
            "FTA": 25,
            "MIN": 320,
        },
    ]

    result = pipeline._run_sync(date_override=target_date)
    assert result.status == ApiStatus.SUCCESS

    new_rows = list(
        PlayerSeasonStats.select().where(PlayerSeasonStats.as_of_date == target_date)
    )
    assert len(new_rows) == 1
    row = new_rows[0]
    assert row.player_id == 2
    assert row.gp == 10
    assert float(row.rost_pct) == pytest.approx(29.8, abs=1e-4)


@pytest.mark.integration
def test_season_stats_survive_espn_being_unavailable(integration_db) -> None:
    """ESPN supplies ownership, the NBA API supplies the actual season totals.

    ESPN publishes one season at a time and 404s the rest, so it is unreachable
    for weeks around the rollover. Losing the totals for that whole window
    because an enrichment lookup failed is the wrong trade.
    """
    import requests

    target_date = date(2026, 2, 14)
    Player.upsert_player(player_id=1, name="Only Player")

    pipeline = PlayerSeasonStatsPipeline()

    def espn_is_down():
        raise requests.HTTPError("404 Client Error:  for url: .../seasons/2027/...")

    pipeline.espn_extractor.get_player_data = espn_is_down
    pipeline.nba_extractor.get_league_leaders = lambda *_: [
        {
            "PLAYER_ID": 1, "PLAYER": "Only Player", "TEAM": "BOS", "GP": 10,
            "PTS": 90, "REB": 33, "AST": 23, "STL": 6, "BLK": 3, "TOV": 14,
            "FGM": 32, "FGA": 74, "FG3M": 11, "FG3A": 28, "FTM": 12, "FTA": 14,
            "MIN": 300,
        },
    ]

    result = pipeline._run_sync(date_override=target_date)

    assert result.status == ApiStatus.SUCCESS
    row = PlayerSeasonStats.get(PlayerSeasonStats.as_of_date == target_date)
    assert row.player_id == 1 and row.gp == 10 and row.pts == 90
    # Null, not 0: 0 would claim ESPN told us nobody owns him.
    assert row.rost_pct is None


@pytest.mark.integration
def test_player_rolling_stats_computes_window_percentages_from_totals(integration_db) -> None:
    target_date = date(2026, 2, 20)
    Player.upsert_player(player_id=201939, name="Stephen Curry")

    # Two games inside L7 and one extra game inside L14/L30.
    PlayerGameStats.upsert_game_stats(
        player_id=201939,
        game_date=target_date - timedelta(days=1),
        team_id="GSW",
        stats={
            "fpts": 50,
            "pts": 30,
            "reb": 5,
            "ast": 6,
            "stl": 2,
            "blk": 0,
            "tov": 3,
            "min": 35,
            "fgm": 5,
            "fga": 10,
            "fg3m": 2,
            "fg3a": 5,
            "ftm": 4,
            "fta": 5,
        },
    )
    PlayerGameStats.upsert_game_stats(
        player_id=201939,
        game_date=target_date - timedelta(days=3),
        team_id="GSW",
        stats={
            "fpts": 40,
            "pts": 25,
            "reb": 4,
            "ast": 7,
            "stl": 1,
            "blk": 1,
            "tov": 2,
            "min": 33,
            "fgm": 3,
            "fga": 4,
            "fg3m": 1,
            "fg3a": 3,
            "ftm": 2,
            "fta": 3,
        },
    )
    PlayerGameStats.upsert_game_stats(
        player_id=201939,
        game_date=target_date - timedelta(days=10),
        team_id="GSW",
        stats={
            "fpts": 30,
            "pts": 20,
            "reb": 3,
            "ast": 5,
            "stl": 1,
            "blk": 0,
            "tov": 1,
            "min": 30,
            "fgm": 4,
            "fga": 8,
            "fg3m": 1,
            "fg3a": 2,
            "ftm": 1,
            "fta": 2,
        },
    )

    pipeline = PlayerRollingStatsPipeline()
    result = pipeline._run_sync(date_override=target_date)
    assert result.status == ApiStatus.SUCCESS

    rows = list(
        PlayerRollingStats.select().where(PlayerRollingStats.as_of_date == target_date)
    )
    assert len(rows) == 3  # L7, L14, L30

    l7 = (
        PlayerRollingStats.select()
        .where(
            (PlayerRollingStats.as_of_date == target_date)
            & (PlayerRollingStats.window_days == 7)
            & (PlayerRollingStats.player_id == 201939)
        )
        .first()
    )
    assert l7 is not None
    assert l7.gp == 2
    # FG% computed from totals: (5+3)/(10+4) = 8/14 = 0.5714
    assert float(l7.fg_pct) == pytest.approx(0.5714, abs=1e-4)
    assert float(l7.fpts) == pytest.approx(45.0, abs=1e-4)



# ---------------------------------------------------------------------------
# Readiness: the season dashboards against the night's game log
# ---------------------------------------------------------------------------

NIGHT = date(2026, 4, 8)
SEASON = "2025-26"

_ZERO_LINE = {
    "fpts": 20, "pts": 10, "reb": 4, "ast": 3, "stl": 1, "blk": 0, "tov": 2,
    "min": 30, "fgm": 4, "fga": 9, "fg3m": 1, "fg3a": 3, "ftm": 1, "fta": 2,
}


def _leader(player_id: int, team: str, gp: int) -> dict:
    return {
        "PLAYER_ID": player_id, "PLAYER": f"Player {player_id}", "TEAM": team, "GP": gp,
        "PTS": 90, "REB": 33, "AST": 23, "STL": 6, "BLK": 3, "TOV": 14,
        "FGM": 32, "FGA": 74, "FG3M": 11, "FG3A": 28, "FTM": 12, "FTA": 14, "MIN": 300,
    }


def _game(game_id: str, game_date: date, home: str, away: str, status: str = "final") -> None:
    Game.create(
        game_id=game_id, game_date=game_date, season=SEASON,
        home_team_id=home, away_team_id=away, status=status,
        home_score=110 if status == "final" else None,
        away_score=104 if status == "final" else None,
    )


def _played(player_id: int, team: str, game_id: str | None, game_date: date = NIGHT) -> None:
    Player.upsert_player(player_id=player_id, name=f"Player {player_id}")
    PlayerGameStats.upsert_game_stats(
        player_id=player_id, game_date=game_date, team_id=team,
        stats=dict(_ZERO_LINE), game_id=game_id,
    )


def _season_row(player_id: int, team: str, gp: int, as_of: date) -> None:
    PlayerSeasonStats.upsert_season_stats(
        player_id=player_id, as_of_date=as_of, season=SEASON, team_id=team,
        stats={**_ZERO_LINE, "gp": gp, "rost_pct": 10.0},
    )


@pytest.mark.integration
def test_season_stats_wait_for_every_player_in_the_nights_game_log(integration_db) -> None:
    """A partial LeagueLeaders update fails the run, and the retry completes it."""
    _game("0022501180", NIGHT, "BOS", "NYK")
    _game("0022501185", NIGHT, "PHX", "LAL")
    _played(1, "BOS", "0022501180")   # early game
    _played(2, "PHX", "0022501185")   # late game
    _season_row(1, "BOS", 63, NIGHT - timedelta(days=2))
    _season_row(2, "PHX", 63, NIGHT - timedelta(days=2))

    pipeline = PlayerSeasonStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {}

    # First poll: the early game has reached the dashboard, the late one has not.
    pipeline.nba_extractor.get_league_leaders = lambda *_: [
        _leader(1, "BOS", 64), _leader(2, "PHX", 63),
    ]
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.ERROR
    assert "1 of 2 players" in result.error
    assert "Data not ready yet" in result.error
    assert not PlayerSeasonStats.select().where(PlayerSeasonStats.as_of_date == NIGHT).exists()

    # Next poll: the dashboard has caught up.
    pipeline.nba_extractor.get_league_leaders = lambda *_: [
        _leader(1, "BOS", 64), _leader(2, "PHX", 64),
    ]
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.SUCCESS
    rows = {
        row.player_id: row.gp
        for row in PlayerSeasonStats.select().where(PlayerSeasonStats.as_of_date == NIGHT)
    }
    assert rows == {1: 64, 2: 64}

    # A re-run of a night already written finds nothing new and is not held.
    result = pipeline._run_sync(nba_date=NIGHT)
    assert result.status == ApiStatus.SUCCESS
    assert result.records_processed == 0


@pytest.mark.integration
def test_season_totals_follow_a_correction_between_games(integration_db) -> None:
    """The NBA takes a turnover back after his row was written: the row is put right where it stands."""
    _game("0022501180", NIGHT, "BOS", "NYK")
    _played(1, "BOS", "0022501180")
    _season_row(1, "BOS", 63, NIGHT - timedelta(days=2))

    # Player 2 last played two nights ago, for PHX, and has been traded since.
    Player.upsert_player(player_id=2, name="Player 2")
    feed = _leader(2, "LAL", 40)
    totals = season_totals(feed)
    last_played, the_game_before = NIGHT - timedelta(days=2), NIGHT - timedelta(days=5)
    _season_row(2, "PHX", 39, the_game_before)
    PlayerSeasonStats.upsert_season_stats(
        player_id=2, as_of_date=last_played, season=SEASON, team_id="PHX",
        stats={**totals, "tov": totals["tov"] + 1, "gp": 40, "min": 299, "fpts": 1, "rost_pct": 10.0},
    )
    written_at = PlayerSeasonStats.get(
        PlayerSeasonStats.player_id == 2, PlayerSeasonStats.as_of_date == last_played
    ).updated_at

    pipeline = PlayerSeasonStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {"player 2": {"rost_pct": 55.0}}
    pipeline.nba_extractor.get_league_leaders = lambda *_: [_leader(1, "BOS", 64), feed]
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.SUCCESS
    assert result.records_processed == 2  # player 1's new row, player 2's rewritten one
    newest, older = (
        PlayerSeasonStats.select()
        .where(PlayerSeasonStats.player_id == 2)
        .order_by(PlayerSeasonStats.as_of_date.desc())
    )
    # Still the night he last played, his team that night and its ownership figure.
    assert (newest.as_of_date, newest.team_id, float(newest.rost_pct)) == (last_played, "PHX", 10.0)
    assert {column: getattr(newest, column) for column in totals} == totals
    assert (newest.gp, newest.min, newest.fpts) == (40, 300, calculate_fantasy_points(totals))
    assert newest.updated_at > written_at
    # The row before it is history: whatever it held, it holds.
    assert (older.as_of_date, older.gp, older.tov) == (the_game_before, 39, _ZERO_LINE["tov"])

    # The next night finds the two agreeing and writes nothing.
    result = pipeline._run_sync(nba_date=NIGHT)
    assert result.status == ApiStatus.SUCCESS
    assert result.records_processed == 0


@pytest.mark.integration
def test_team_stats_wait_for_every_team_that_played_that_night(integration_db) -> None:
    """A dashboard missing the late game fails the run before any team is written."""
    # Before the night: BOS and NYK two finals each, PHX and LAL one each.
    _game("0022501100", NIGHT - timedelta(days=3), "BOS", "NYK")
    _game("0022501110", NIGHT - timedelta(days=2), "NYK", "BOS")
    _game("0022501120", NIGHT - timedelta(days=2), "PHX", "LAL")
    # Not regular season, and not this season: neither counts.
    _game("0062500001", NIGHT - timedelta(days=1), "PHX", "LAL")
    Game.create(
        game_id="0022401100", game_date=date(2025, 4, 1), season="2024-25",
        home_team_id="PHX", away_team_id="LAL", status="final",
        home_score=101, away_score=99,
    )
    # The night: the early game is final in the schedule; the late one is
    # still "scheduled" there, and only the game log says it was played.
    _game("0022501180", NIGHT, "BOS", "NYK")
    _game("0022501185", NIGHT, "PHX", "LAL", status="scheduled")
    _played(1, "BOS", "0022501180")
    _played(2, "NYK", "0022501180")
    _played(3, "PHX", "0022501185")
    _played(4, "LAL", "0022501185")

    def dashboard(gp: dict[str, int]) -> list[dict]:
        return [
            {"TEAM_ABBREVIATION": team, "TEAM_NAME": team, "GP": games, "W": 1, "L": games - 1}
            for team, games in gp.items()
        ]

    pipeline = TeamStatsPipeline()

    pipeline.nba_extractor.get_team_stats = lambda *_: dashboard(
        {"BOS": 3, "NYK": 3, "PHX": 1, "LAL": 1, "DEN": 2}
    )
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.ERROR
    assert "2 team(s)" in result.error
    assert "LAL, PHX" in result.error
    assert "Data not ready yet" in result.error
    assert TeamStats.select().count() == 0

    pipeline.nba_extractor.get_team_stats = lambda *_: dashboard(
        {"BOS": 3, "NYK": 3, "PHX": 2, "LAL": 2, "DEN": 2}
    )
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.SUCCESS
    rows = {
        row.team_id: row.gp
        for row in TeamStats.select().where(TeamStats.as_of_date == NIGHT)
    }
    assert rows == {"BOS": 3, "NYK": 3, "PHX": 2, "LAL": 2, "DEN": 2}


@pytest.mark.integration
def test_team_stats_are_not_held_on_a_day_without_games(integration_db) -> None:
    """A manual run the morning after: today's games are scheduled, nothing is played."""
    _game("0022501120", NIGHT - timedelta(days=1), "PHX", "LAL")
    _game("0022501185", NIGHT, "PHX", "LAL", status="scheduled")

    pipeline = TeamStatsPipeline()
    pipeline.nba_extractor.get_team_stats = lambda *_: [
        {"TEAM_ABBREVIATION": "PHX", "GP": 1, "W": 1, "L": 0},
        {"TEAM_ABBREVIATION": "LAL", "GP": 1, "W": 0, "L": 1},
    ]
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.SUCCESS
    assert TeamStats.select().where(TeamStats.as_of_date == NIGHT).count() == 2


@pytest.mark.integration
def test_the_cup_final_holds_neither_pipeline(integration_db) -> None:
    """The game log carries the Cup final; the season dashboards never count it.

    2025-12-16 left 18 such rows (NYK and SAS). Waiting on those players would
    fail both pipelines on every poll of that night.
    """
    _game("0062500001", NIGHT, "NYK", "SAS")
    _played(1, "NYK", "0062500001")
    _played(2, "SAS", "0062500001")
    _season_row(1, "NYK", 25, NIGHT - timedelta(days=3))
    _season_row(2, "SAS", 25, NIGHT - timedelta(days=3))

    season = PlayerSeasonStatsPipeline()
    season.espn_extractor.get_player_data = lambda: {}
    season.nba_extractor.get_league_leaders = lambda *_: [
        _leader(1, "NYK", 25), _leader(2, "SAS", 25),
    ]
    assert season._run_sync(nba_date=NIGHT).status == ApiStatus.SUCCESS

    teams = TeamStatsPipeline()
    teams.nba_extractor.get_team_stats = lambda *_: [
        {"TEAM_ABBREVIATION": "NYK", "GP": 25, "W": 18, "L": 7},
        {"TEAM_ABBREVIATION": "SAS", "GP": 25, "W": 17, "L": 8},
    ]
    assert teams._run_sync(nba_date=NIGHT).status == ApiStatus.SUCCESS


def _team_dashboard(gp: dict[str, int]) -> list[dict]:
    return [
        {"TEAM_ABBREVIATION": team, "TEAM_NAME": team, "GP": games, "W": 1, "L": games - 1}
        for team, games in gp.items()
    ]


@pytest.mark.integration
def test_a_playoff_game_the_schedule_does_not_have_holds_neither_pipeline(integration_db) -> None:
    """The first playoff weekend: one series is in the schedule, the next is not yet.

    The schedule learns a playoff game once its teams are named, so a game
    played before the next sync lands in the game log without a game id.
    Nothing says what kind of game that row is but the night it was played
    on, and no season dashboard moves on a playoff night. Counted as regular
    season, those rows failed both pipelines on every poll.
    """
    night = date(2026, 4, 18)
    _game("0022501190", night - timedelta(days=6), "BOS", "PHI")
    _game("0042500111", night, "DET", "ORL")
    _played(1, "DET", "0042500111", night)
    _played(2, "ORL", "0042500111", night)
    # 0042500161 is not in nba.games, so its rows are stored without an id.
    _played(3, "BOS", "0042500161", night)
    _played(4, "PHI", "0042500161", night)
    assert PlayerGameStats.get(PlayerGameStats.player == 3).game_id is None
    for player_id, team in ((1, "DET"), (2, "ORL"), (3, "BOS"), (4, "PHI")):
        _season_row(player_id, team, 70, night - timedelta(days=6))

    season = PlayerSeasonStatsPipeline()
    season.espn_extractor.get_player_data = lambda: {}
    season.nba_extractor.get_league_leaders = lambda *_: [
        _leader(1, "DET", 70), _leader(2, "ORL", 70), _leader(3, "BOS", 70), _leader(4, "PHI", 70),
    ]
    teams = TeamStatsPipeline()
    teams.nba_extractor.get_team_stats = lambda *_: _team_dashboard(
        {"DET": 1, "ORL": 1, "BOS": 1, "PHI": 1}
    )

    statuses = {
        pipeline.config.name: pipeline._run_sync(nba_date=night).status
        for pipeline in (season, teams)
    }

    assert statuses == {
        "player_season_stats": ApiStatus.SUCCESS,
        "team_stats": ApiStatus.SUCCESS,
    }


@pytest.mark.integration
def test_a_regular_season_game_the_schedule_does_not_have_is_still_waited_for(integration_db) -> None:
    """The other half of the rule: on a regular-season night a row without an id counts."""
    _game("0022501180", NIGHT, "BOS", "NYK")
    _played(1, "BOS", "0022501180")
    _played(2, "PHX", "0022501185")  # not in nba.games
    assert PlayerGameStats.get(PlayerGameStats.player == 2).game_id is None
    _season_row(1, "BOS", 63, NIGHT - timedelta(days=2))
    _season_row(2, "PHX", 63, NIGHT - timedelta(days=2))

    season = PlayerSeasonStatsPipeline()
    season.espn_extractor.get_player_data = lambda: {}
    season.nba_extractor.get_league_leaders = lambda *_: [
        _leader(1, "BOS", 64), _leader(2, "PHX", 63),
    ]
    result = season._run_sync(nba_date=NIGHT)
    assert result.status == ApiStatus.ERROR
    assert "1 of 2 players" in result.error

    teams = TeamStatsPipeline()
    teams.nba_extractor.get_team_stats = lambda *_: _team_dashboard(
        {"BOS": 1, "NYK": 1, "PHX": 0}
    )
    result = teams._run_sync(nba_date=NIGHT)
    assert result.status == ApiStatus.ERROR
    assert "1 team(s)" in result.error and "PHX" in result.error


@pytest.mark.integration
def test_a_backfill_run_during_the_slate_does_not_hold_the_nights_run(integration_db) -> None:
    """`?date=` for an earlier night, run after tonight's early game reached the API.

    The backfill writes today's totals under the old date, so the early
    player's newest row already holds tonight's game. He never changes again
    and has no row dated tonight: judged against that row, the night's run
    failed on every poll with the API fully caught up, and the late player's
    totals were never written.
    """
    earlier = NIGHT - timedelta(days=2)
    for game_id, home, away, tip_off in (
        ("0022501180", "BOS", "NYK", time(19, 0)),
        ("0022501185", "PHX", "LAL", time(22, 0)),
    ):
        Game.create(
            game_id=game_id, game_date=NIGHT, season=SEASON,
            home_team_id=home, away_team_id=away, status="final",
            home_score=110, away_score=104, start_time_et=tip_off,
        )
    _played(1, "BOS", "0022501180")   # early game
    _played(2, "PHX", "0022501185")   # late game
    _season_row(1, "BOS", 63, earlier - timedelta(days=2))
    _season_row(2, "PHX", 63, earlier - timedelta(days=2))
    # Written days before the night, not when this test ran.
    PlayerSeasonStats.update(updated_at=datetime(2026, 4, 5, 6, 0)).execute()

    pipeline = PlayerSeasonStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {}

    # The backfill, at 20:30 ET: both played the earlier night too, and
    # tonight's early game is already in the dashboard.
    pipeline.nba_extractor.get_league_leaders = lambda *_: [
        _leader(1, "BOS", 65), _leader(2, "PHX", 64),
    ]
    assert pipeline._run_sync(date_override=earlier).status == ApiStatus.SUCCESS
    PlayerSeasonStats.update(updated_at=datetime(2026, 4, 9, 0, 30)).where(
        PlayerSeasonStats.as_of_date == earlier
    ).execute()

    # Tonight's run, with the dashboard fully caught up.
    pipeline.nba_extractor.get_league_leaders = lambda *_: [
        _leader(1, "BOS", 65), _leader(2, "PHX", 65),
    ]
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.SUCCESS
    newest = {
        row.player_id: (row.as_of_date, row.gp)
        for row in PlayerSeasonStats.latest_per_player(SEASON)
    }
    assert newest == {1: (earlier, 65), 2: (NIGHT, 65)}


@pytest.mark.integration
def test_a_player_with_no_season_row_yet_is_held_to_his_games_in_the_log(integration_db) -> None:
    """With nothing to compare his games played against, the game log is the baseline."""
    earlier = NIGHT - timedelta(days=2)
    _game("0022501160", earlier, "PHX", "DEN")
    _game("0022501185", NIGHT, "PHX", "LAL")
    # One game already in the log, and no season row: that night's run never completed.
    _played(2, "PHX", "0022501160", game_date=earlier)
    _played(2, "PHX", "0022501185")
    # A season debut: nothing before tonight.
    _played(3, "LAL", "0022501185")

    pipeline = PlayerSeasonStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {}

    # The dashboard still counts only the earlier game for player 2.
    pipeline.nba_extractor.get_league_leaders = lambda *_: [
        _leader(2, "PHX", 1), _leader(3, "LAL", 1),
    ]
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.ERROR
    assert "1 of 2 players" in result.error
    assert not PlayerSeasonStats.select().where(PlayerSeasonStats.as_of_date == NIGHT).exists()

    # Tonight's game lands: both are written, the debut on its first game.
    pipeline.nba_extractor.get_league_leaders = lambda *_: [
        _leader(2, "PHX", 2), _leader(3, "LAL", 1),
    ]
    result = pipeline._run_sync(nba_date=NIGHT)

    assert result.status == ApiStatus.SUCCESS
    rows = {
        row.player_id: row.gp
        for row in PlayerSeasonStats.select().where(PlayerSeasonStats.as_of_date == NIGHT)
    }
    assert rows == {2: 2, 3: 1}
