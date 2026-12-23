"""
`services.board_facts` against Postgres: what the standard boards are valued on, read as the
features service's request. The newest preseason projection with each player's last qualifying
season's team, each player's newest row of this season, the newest live projection no older than
two days (the analyst's own for the shadow pair), where each player plays now, and today's flags
in the board's vocabulary.
"""

from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pytest
from cv_core import season_calendar

from db.base import db
from cv_core.db.models.nba.player_injuries import PlayerInjury
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.player_projections import PlayerProjection
from cv_core.db.models.nba.player_season_stats import PlayerSeasonStats
from cv_core.db.models.nba.players import Player
from services import board_facts

pytestmark = pytest.mark.integration

SEASON = "2026-27"
TODAY = date(2026, 12, 11)
SETTINGS = SimpleNamespace(nba_season=SEASON)
WEMBY, ROOKIE, VETERAN, NOBODY = 1641705, 1642001, 201142, 1630000


@pytest.fixture(autouse=True)
def facts(integration_db, clean_integration_tables, monkeypatch):
    db.create_tables([PlayerProjection], safe=True)
    db.execute_sql("TRUNCATE TABLE nba.player_projections, nba.player_profiles RESTART IDENTITY CASCADE")
    # today's flags are read for the NBA's own day; pin it
    monkeypatch.setattr(board_facts, "nba_date_et", lambda: TODAY)
    for pid, name in ((WEMBY, "Victor Wembanyama"), (ROOKIE, "A Rookie"), (VETERAN, "A Veteran"), (NOBODY, "Nobody")):
        Player.create(id=pid, name=name, name_normalized=name.lower())
    stamp = datetime.utcnow()
    PlayerProfile.create(player=WEMBY, team="SAS", updated_at=stamp)
    PlayerProfile.create(player=VETERAN, team="BOS", updated_at=stamp)
    PlayerProfile.create(player=NOBODY, team=None, updated_at=stamp)

    line = {"pts": 24.5, "reb": 11.25, "ast": 3.5, "stl": 1.2, "blk": 3.6, "tov": 3.1, "fgm": 9.0, "fga": 18.5,
            "fg3m": 2.1, "fg3a": 6.0, "ftm": 4.4, "fta": 5.5, "min": 33.0}
    # an older preseason snapshot is not read
    PlayerProjection.record_projection(player_id=WEMBY, season=SEASON, as_of_date=date(2026, 10, 1),
                                       line=dict(line, pts=10.0), projected_gp=50, source="cv")
    PlayerProjection.record_projection(player_id=WEMBY, season=SEASON, as_of_date=date(2026, 10, 15), line=line,
                                       projected_gp=70, raw={"dd_rate": 0.6, "td_rate": 0.05}, source="cv")
    PlayerProjection.record_projection(player_id=ROOKIE, season=SEASON, as_of_date=date(2026, 10, 15),
                                       line={"pts": 9.0}, source="cv")
    PlayerProjection.record_projection(player_id=VETERAN, season=SEASON, as_of_date=date(2026, 10, 15),
                                       line={"pts": 15.0, "min": 28.0}, projected_gp=60, source="cv")

    timeline = [["2026-12-11", "2027-04-12", 55, 0.95, 33.0, 1.0]]
    for source, as_of, pts in (("cv_live", TODAY, 26.0), ("cv_live", TODAY - timedelta(days=1), 20.0),
                               ("cv_live_shadow", TODAY - timedelta(days=1), 27.0)):
        PlayerProjection.record_projection(player_id=WEMBY, season=SEASON, as_of_date=as_of, line=dict(line, pts=pts),
                                           projected_gp=55, raw={"team": "SAS", "timeline": timeline}, source=source)

    def season_row(pid, season, as_of, gp, team, pts):
        PlayerSeasonStats.create(player=pid, team=team, as_of_date=as_of, season=season, gp=gp, fpts=pts * 2, pts=pts,
                                 reb=gp * 10, ast=gp * 3, stl=gp, blk=gp * 3, tov=gp * 3, min=gp * 33, fgm=gp * 9,
                                 fga=gp * 18, fg3m=gp * 2, fg3a=gp * 6, ftm=gp * 4, fta=gp * 5)

    # last seasons: the veteran's last qualifying one is two back (he missed last season)
    season_row(WEMBY, "2025-26", date(2026, 4, 12), 64, "SAS", 1600)
    season_row(VETERAN, "2025-26", date(2026, 4, 12), 4, "MIA", 40)
    season_row(VETERAN, "2024-25", date(2025, 4, 13), 70, "BOS", 1100)
    # this season: the newest row of each player
    season_row(WEMBY, SEASON, date(2026, 12, 9), 20, "SAS", 500)
    season_row(WEMBY, SEASON, date(2026, 12, 10), 21, "SAS", 530)
    season_row(VETERAN, SEASON, date(2026, 12, 8), 0, "BOS", 0)

    PlayerInjury.create(player=VETERAN, report_date=TODAY, status="Day-To-Day")
    PlayerInjury.create(player=ROOKIE, report_date=TODAY, status="Available")
    yield


def test_a_mornings_request_carries_every_fact_the_boards_read():
    facts = board_facts.read_daily(settings=SETTINGS, today=TODAY)

    assert facts.in_season and facts.season == SEASON
    request = facts.request
    assert (request["season"], request["today"], request["in_season"]) == (SEASON, "2026-12-11", True)
    by_id = {p["player_id"]: p for p in request["projections"]}
    assert sorted(by_id) == sorted([WEMBY, ROOKIE, VETERAN])
    wemby = by_id[WEMBY]
    assert wemby["line"]["pts"] == 24.5 and wemby["line"]["reb"] == 11.25
    assert (wemby["projected_gp"], wemby["dd_rate"], wemby["td_rate"], wemby["team"]) == (70, 0.6, 0.05, "SAS")
    # a stat the projection left out is 0; a player with no qualifying season has no team
    assert by_id[ROOKIE]["line"]["reb"] == 0.0 and by_id[ROOKIE]["team"] is None
    assert by_id[ROOKIE]["projected_gp"] is None and by_id[ROOKIE]["dd_rate"] is None
    # the veteran's walks back past the season he missed
    assert by_id[VETERAN]["team"] == "BOS"

    # this season: each player's newest row, a player with no game left out
    (row,) = request["season_rows"]
    assert (row["player_id"], row["gp"], row["totals"]["pts"], row["fpts"], row["team"]) == (WEMBY, 21, 530.0, 1060.0, "SAS")
    assert facts.season_as_of == date(2026, 12, 10)

    # this morning's live projection, as stored
    live = request["live"]
    assert live["as_of"] == "2026-12-11"
    (live_row,) = live["rows"]
    assert (live_row["player_id"], live_row["team"], live_row["line"]["pts"]) == (WEMBY, "SAS", 26.0)
    assert live_row["timeline"] == [["2026-12-11", "2027-04-12", 55, 0.95, 33.0, 1.0]]

    assert request["current_team"] == {str(WEMBY): "SAS", str(VETERAN): "BOS"}
    assert facts.injuries == {VETERAN: "DAY_TO_DAY"}
    assert request["scoring"]["weights"][:2] == [("pts", 1.0), ("reb", 1.0)]
    assert [c["key"] for c in request["scoring"]["categories"]][:2] == ["fg_pct", "ft_pct"]
    spans = [w["game_span"] for w in season_calendar.iter_weeks(SEASON)]
    assert [len(w["days"]) for w in request["calendar"]] == spans
    assert request["calendar"][0]["number"] == 1 and "SAS" in {t for d in request["calendar"][0]["days"] for t in d}


def test_the_shadow_pair_reads_the_analysts_projection():
    live = board_facts.read_daily(shadow=True, settings=SETTINGS, today=TODAY).request["live"]
    assert live["as_of"] == "2026-12-10" and live["rows"][0]["line"]["pts"] == 27.0


def test_a_live_projection_older_than_two_days_prices_nothing():
    live = board_facts.read_daily(settings=SETTINGS, today=TODAY + timedelta(days=3)).request["live"]
    assert live is None


def test_before_opening_night_the_projection_is_all():
    facts = board_facts.read_daily(settings=SETTINGS, today=date(2026, 10, 1))
    assert not facts.in_season
    assert facts.request["season_rows"] == [] and facts.request["live"] is None and facts.injuries == {}


def test_without_a_projection_of_our_own_the_backend_answers():
    db.execute_sql("DELETE FROM nba.player_projections WHERE source = 'cv'")
    assert board_facts.read_daily(settings=SETTINGS, today=TODAY) is None
