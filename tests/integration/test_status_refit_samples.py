"""
What the morning's refit is made from, against Postgres
(services/facts/status_refit.py): the report log, the slate and the stats lines in,
each player's status at 10 AM ET and whether he played out. The fit itself is the
engine's, tested there.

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
from services.facts.transformers import normalize_name
from services.facts.status_refit import collect_samples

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

    # Three games each in the weeks before, the traded guard's for Dallas. The two-way guard has never played.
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


def test_each_graded_player_at_ten_and_whether_he_played(log):
    samples, dates = collect_samples(WEDNESDAY - timedelta(days=6), WEDNESDAY, NOW)

    assert dates == {WEDNESDAY}
    assert {(s["player_id"], s["status"], s["played"]) for s in samples} == {
        (WEMBY, "questionable", True),
        (BENCH, "questionable", False),
        (DAVIS, "out", False),
        # on ESPN fantasy's carried out, which it took back in the afternoon
        (IRVING, "out", True),
        # graded on Dallas's game, though his profile is the Knicks'
        (TRADED, "probable", True),
    }
    # Hart's game has no lines yet, and the two-way forward was named only by the box score
    assert len(samples) == 5 and {s["game_date"] for s in samples} == {WEDNESDAY.isoformat()}


def test_nothing_graded_before_the_lines_are_in(log):
    PlayerGameStats.delete().where(PlayerGameStats.game_date == WEDNESDAY).execute()

    assert collect_samples(WEDNESDAY - timedelta(days=6), WEDNESDAY, NOW) == ([], set())


def test_a_status_after_ten_is_not_the_mornings(log):
    report(TRADED, WEDNESDAY, "espn_injuries", "out", "2026-11-18T15:30:00")        # 10:30 AM ET
    samples, _ = collect_samples(WEDNESDAY, WEDNESDAY, NOW)

    assert next(s["status"] for s in samples if s["player_id"] == TRADED) == "probable"
