"""
Chance by status, its reads against Postgres (services/status_chances.py): the
report log, the slate, the stats lines and the minutes before the date in, each
player's status at 10 AM ET and at the tip, graded and split by role, out. The
fit and the check themselves are tested in tests/unit/test_status_chances.py.

Wednesday Nov 18 has Spurs-Mavericks at 8 PM ET (01:00 UTC) and Knicks-Celtics
at 10 (03:00 UTC). It is past both tips; Spurs-Mavericks' lines are in and
Knicks-Celtics' are not, so only the first game is graded. Tuesday's only game
tipped before the first polls of the date, so Tuesday is not counted.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

import pytest

from cv_core.db.models.nba.availability import AvailabilityReport
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from pipelines.transformers import normalize_name
from services.status_chances import build_status_chances

pytestmark = pytest.mark.integration

TUESDAY, WEDNESDAY = date(2026, 11, 17), date(2026, 11, 18)
NOW = datetime.fromisoformat("2026-11-19T06:00:00+00:00")
SPURS_MAVS, KNICKS_CELTICS, TUESDAY_GAME = "0022600251", "0022600252", "0022600240"
WEMBY, BENCH, DAVIS, IRVING, HART, INACTIVE, TRADED = 1641705, 1642990, 203076, 202681, 1628404, 1642991, 1630162
PLAYERS = {
    WEMBY: ("Victor Wembanyama", "SAS"),
    BENCH: ("Two Way Guard", "SAS"),
    DAVIS: ("Anthony Davis", "DAL"),
    IRVING: ("Kyrie Irving", "DAL"),
    HART: ("Josh Hart", "NYK"),
    INACTIVE: ("Two Way Forward", "SAS"),
    # Traded to the Knicks since; on Wednesday he played for Dallas.
    TRADED: ("Traded Guard", "NYK"),
}
CONFIDENCE = {"nba_boxscore": 100, "espn_injuries": 80, "espn_fantasy": 70}


def report(pid: int, day: date, source: str, status: str, at: str, game_id: str | None = None) -> None:
    AvailabilityReport.create(
        player=pid, game_date=day, source=source, status=status, game_id=game_id,
        observed_at=datetime.fromisoformat(at), confidence=CONFIDENCE[source],
    )


def line(pid: int, team: str, game_id: str, day: date, minutes: int = 30) -> None:
    PlayerGameStats.create(
        player=pid, team=team, game_date=day, game=game_id, fpts=20, pts=10, reb=3, ast=2, stl=1, blk=0,
        tov=1, min=minutes, fgm=4, fga=9, fg3m=1, fg3a=3, ftm=1, fta=2,
    )


@pytest.fixture
def log(integration_db):
    for pid, (name, team) in PLAYERS.items():
        Player.create(id=pid, name=name, name_normalized=normalize_name(name))
        PlayerProfile.create(player=pid, team=team, to_year=None)
    Game.create(game_id=TUESDAY_GAME, game_date=TUESDAY, season="2026-27", home_team="SAS", away_team="MIA",
                start_time_et=time(19, 30))
    Game.create(game_id=SPURS_MAVS, game_date=WEDNESDAY, season="2026-27", home_team="SAS", away_team="DAL",
                start_time_et=time(20, 0))
    Game.create(game_id=KNICKS_CELTICS, game_date=WEDNESDAY, season="2026-27", home_team="NYK", away_team="BOS",
                start_time_et=time(22, 0))

    # Wembanyama, Davis and Irving are regulars: three games of 30 minutes in the weeks before.
    # The two-way guard has never played.
    for i, earlier in enumerate((date(2026, 11, 8), date(2026, 11, 11), date(2026, 11, 14))):
        game_id = f"00226002{i:02d}"
        Game.create(game_id=game_id, game_date=earlier, season="2026-27", home_team="SAS", away_team="DAL",
                    start_time_et=time(20, 0))
        for pid, team in ((WEMBY, "SAS"), (DAVIS, "DAL"), (IRVING, "DAL"), (TRADED, "DAL")):
            line(pid, team, game_id, earlier)

    # Tuesday: first polled at 10 PM ET, after its 7:30 tip.
    report(WEMBY, TUESDAY, "espn_injuries", "questionable", "2026-11-18T03:00:00")
    report(WEMBY, TUESDAY, "espn_fantasy", "questionable", "2026-11-18T03:00:00")

    # Wednesday's first polls, at 6 AM ET.
    report(WEMBY, WEDNESDAY, "espn_injuries", "questionable", "2026-11-18T11:00:00")
    report(WEMBY, WEDNESDAY, "espn_fantasy", "questionable", "2026-11-18T11:00:00")
    report(BENCH, WEDNESDAY, "espn_fantasy", "questionable", "2026-11-18T11:00:00")
    report(DAVIS, WEDNESDAY, "espn_injuries", "out", "2026-11-18T11:00:00")
    # Irving's out is ESPN fantasy's from Tuesday's game, cleared at 3 PM ET.
    report(IRVING, WEDNESDAY, "espn_fantasy", "out", "2026-11-18T11:00:00")
    report(IRVING, WEDNESDAY, "espn_fantasy", "available", "2026-11-18T20:00:00")
    report(HART, WEDNESDAY, "espn_injuries", "questionable", "2026-11-18T11:00:00")
    # The traded guard was probable for Dallas that morning, and played for Dallas.
    report(TRADED, WEDNESDAY, "espn_injuries", "probable", "2026-11-18T11:00:00")

    # The Spurs-Mavericks box score half an hour before the tip; the two-way guard is not in it.
    # A two-way forward no source named is on its inactive list: left out, as the scorecard leaves him.
    for pid, status in ((WEMBY, "active"), (DAVIS, "inactive"), (IRVING, "active"), (INACTIVE, "inactive")):
        report(pid, WEDNESDAY, "nba_boxscore", status, "2026-11-19T00:30:00", game_id=SPURS_MAVS)
    line(WEMBY, "SAS", SPURS_MAVS, WEDNESDAY)
    line(IRVING, "DAL", SPURS_MAVS, WEDNESDAY)
    line(TRADED, "DAL", SPURS_MAVS, WEDNESDAY)


def counts(read, status: str) -> tuple[tuple[int, int], tuple[int, int]]:
    row = next(r for r in read.statuses if r.status == status)
    return (row.regulars.played, row.regulars.players), (row.others.played, row.others.players)


def test_reads_each_graded_player_at_ten_and_at_the_tip(log):
    result = build_status_chances(7, now=NOW)

    # 1 AM ET Thursday is still Wednesday's game date.
    assert (result.since, result.until, result.available, result.dates) == (
        WEDNESDAY - timedelta(days=6), WEDNESDAY, True, 1,
    )
    morning, tip = result.reads
    assert (morning.read, tip.read) == ("morning", "tip")

    # At 10 AM: Wembanyama (played) and the two-way guard (sat) questionable; Davis (sat)
    # and Irving (played, on ESPN fantasy's carried out) out. Hart's game has no lines yet.
    assert counts(morning, "questionable") == ((1, 1), (0, 1))
    assert counts(morning, "out") == ((1, 2), (0, 0))
    # At the tip the box score has spoken for the three in it; the guard is still questionable.
    assert counts(tip, "available") == ((2, 2), (0, 0))
    # Davis alone: the two-way forward, named only by the box score, is not graded.
    assert counts(tip, "out") == ((0, 1), (0, 0))
    # The traded guard is graded on Dallas's game, though his profile is the Knicks'.
    assert counts(morning, "probable") == ((1, 1), (0, 0))
    assert counts(tip, "probable") == ((1, 1), (0, 0))
    assert counts(tip, "questionable") == ((0, 0), (0, 1))

    questionable = next(r for r in morning.statuses if r.status == "questionable")
    assert questionable.fixed == 0.15
    assert questionable.everyone.share == 0.5
    # One date: nothing held out to check on.
    assert morning.check.test_players == 0 and not result.gate_met


def test_nothing_graded_before_the_lines_are_in(log):
    PlayerGameStats.delete().where(PlayerGameStats.game_date == WEDNESDAY).execute()

    result = build_status_chances(7, now=NOW)

    assert (result.available, result.dates) == (False, 0)
    assert all(row.everyone.players == 0 for read in result.reads for row in read.statuses)


def test_the_role_counts_only_the_lines_the_projection_prices_him_from(log):
    # Two regular-season games and the Cup final at 30 minutes: three games, but the live
    # projection reads regular-season lines only, so he is fitted where he is priced, with the others
    cup = 1642992
    Player.create(id=cup, name="Cup Wing", name_normalized=normalize_name("Cup Wing"))
    PlayerProfile.create(player=cup, team="SAS", to_year=None)
    Game.create(game_id="0062600001", game_date=date(2026, 11, 15), season="2026-27", home_team="SAS",
                away_team="NYK", start_time_et=time(20, 30))
    for game_id, day in (("0022600200", date(2026, 11, 8)), ("0022600201", date(2026, 11, 11)),
                         ("0062600001", date(2026, 11, 15))):
        line(cup, "SAS", game_id, day)
    report(cup, WEDNESDAY, "espn_injuries", "doubtful", "2026-11-18T11:00:00")
    line(cup, "SAS", SPURS_MAVS, WEDNESDAY)

    morning, _tip = build_status_chances(7, now=NOW).reads

    assert counts(morning, "doubtful") == ((0, 0), (1, 1))
