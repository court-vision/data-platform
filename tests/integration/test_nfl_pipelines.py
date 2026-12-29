"""Football's two pipelines on one database: what each source has the say on (services/nfl_store.py), whichever ran last."""

import asyncio
from datetime import datetime, timezone

import pytest
from freezegun import freeze_time

from cv_core.db.models.nfl import Game, Player, PlayerWeek, WeekReport
from db.base import db
from pipelines import nfl_week, run_pipeline
from pipelines.extractors.espn_nfl import EspnNflExtractor
from pipelines.extractors.nflverse import NflverseExtractor, NotPublished
from schemas.common import ApiStatus
from services import nfl_store
from tests.unit.test_nfl_transforms import BIJAN, KELCE, MAHOMES, PEOPLE, game, roster, stats

pytestmark = pytest.mark.integration

TABLES = [Player, Game, PlayerWeek, WeekReport]
NOW = "2026-12-22 12:00:00"


def _empty():
    for table in TABLES:
        table.delete().execute()


@pytest.fixture
def sources(integration_db, monkeypatch):
    """Both sources as they stand on the Tuesday after week 15. A test changes what they say between runs."""
    db.execute_sql("CREATE SCHEMA IF NOT EXISTS nfl")
    db.create_tables(TABLES, safe=True)      # only where the backend's migrations haven't made them
    _empty()

    class Sources:
        week = 16
        listed = {MAHOMES: ("Patrick Mahomes", 1, 12, "ACTIVE"), KELCE: ("Travis Kelce", 4, 12, "ACTIVE"), BIJAN: ("Bijan Robinson Jr.", 2, 1, "ACTIVE")}
        lines = {(BIJAN, 16): {"24": 80}, (KELCE, 16): {"53": 6}, (KELCE, 15): {"53": 5}}
        schedule = {1: (15, 12, 1, datetime(2026, 12, 20, 18, tzinfo=timezone.utc), True), 2: (16, 1, 12, datetime(2026, 12, 27, 18, tzinfo=timezone.utc), False)}
        files = {
            "players/players": PEOPLE,
            "schedules/games": [game(1, 15, "KC", "ATL", ("30", "20"), home_qb_id="00-M"), game(2, 16, "ATL", "KC", gameday="2026-12-27")],
            "weekly_rosters/roster_weekly_2026": [
                roster("00-M", "KC", "QB"), roster("00-K", "KC", "TE"), roster("00-B", "ATL", "RB"),
                roster("00-M", "KC", "QB", week=16), roster("00-K", "KC", "TE", "RES", week=16)],
            "stats_player/stats_player_week_2026": [
                stats("00-M", "KC", "QB", passing_yards="300"), stats("00-B", "ATL", "RB", rushing_yards="90"), stats("00-K", "KC", "TE", receptions="1")],
            "stats_team/stats_team_week_2026": [], "snap_counts/snap_counts_2026": [], "injuries/injuries_2026": [], "depth_charts/depth_charts_2026": [],
        }

        def pro_teams(self, season):
            return [{"id": t, "name": name, "proGamesByScoringPeriod": {
                str(week): [{"id": i, "date": int(at.timestamp() * 1000), "homeProTeamId": home, "awayProTeamId": away, "statsOfficial": over}]
                for i, (week, home, away, at, over) in self.schedule.items()}} for t, name in ((12, "Chiefs"), (1, "Falcons"))]

        def players(self, season, weeks):
            return [{"id": i, "fullName": name, "defaultPositionId": position, "proTeamId": team, "injuryStatus": status, "stats": [
                {"statSourceId": 1, "statSplitTypeId": 1, "seasonId": season, "scoringPeriodId": w, "proTeamId": team, "stats": self.lines.get((i, w), {})}
                for w in weeks]} for i, (name, position, team, status) in self.listed.items()]

        def rows(self, file, columns):
            if file not in self.files:
                raise NotPublished(file)
            return iter(self.files[file])

        @staticmethod
        def run(name, **options):
            with freeze_time(NOW):
                result = asyncio.run(run_pipeline(name, options=options))
            db.connect(reuse_if_open=True)
            assert result.status == ApiStatus.SUCCESS, result.error
            return result.records_processed

    state = Sources()
    state.files, state.listed, state.lines, state.schedule = (dict(getattr(Sources, k)) for k in ("files", "listed", "lines", "schedule"))
    monkeypatch.setattr(nfl_week, "FEWEST_PLAYERS", 3)
    monkeypatch.setattr(EspnNflExtractor, "current_week", lambda self: (2026, state.week))
    monkeypatch.setattr(EspnNflExtractor, "pro_teams", lambda self, season: state.pro_teams(season))
    monkeypatch.setattr(EspnNflExtractor, "players", lambda self, season, weeks: state.players(season, weeks))
    monkeypatch.setattr(NflverseExtractor, "rows", lambda self, file, columns: state.rows(file, columns))
    yield state
    _empty()


def report(player: int, week: int) -> WeekReport:
    return WeekReport.get(WeekReport.player_id == player, WeekReport.week == week, WeekReport.season == 2026)


@pytest.mark.parametrize("order", [("nfl_week", "nfl_stats"), ("nfl_stats", "nfl_week")])
def test_whichever_comes_first_each_has_its_own_say(sources, order):
    for name in order:
        assert sources.run(name) > 0
    bijan = Player.get_by_id(BIJAN)
    assert (bijan.name, bijan.team, bijan.injury_status, bijan.gsis_id, bijan.draft_pick) == ("Bijan Robinson Jr.", "ATL", "ACTIVE", "00-B", 8)
    assert Player.get_by_id(-16012).name == "Chiefs D/ST"
    done, ahead = Game.select().order_by(Game.week)
    assert (done.status, done.home_score, done.spread, ahead.status, ahead.home_score) == (3, 30, 2.5, 1, None)
    kelce = report(KELCE, 16)
    assert (kelce.roster_status, kelce.espn_line) == ("RES", {"rec": 6})
    assert (report(BIJAN, 16).roster_status, report(BIJAN, 16).espn_line) == (None, {"rush_yds": 80})      # no roster of week 16 names him yet
    assert report(MAHOMES, 15).starter is True
    for name in order:                      # nothing new, nothing written: `nfl_week` first tells the rows that nflverse made
        sources.run(name)
    assert [sources.run(name) for name in order] == [0, 0]


def test_somebody_espn_expects_nothing_of_any_more(sources):
    sources.run("nfl_week")
    sources.lines[BIJAN, 16] = {}
    sources.listed[BIJAN] = ("Bijan Robinson", 2, 1, "OUT")
    assert sources.run("nfl_week") == 2
    assert report(BIJAN, 16).espn_line == {} and Player.get_by_id(BIJAN).injury_status == "OUT"
    del sources.listed[BIJAN]               # and then he is let go
    sources.listed[1] = ("Somebody Else", 3, 12, "ACTIVE")
    sources.run("nfl_week")
    assert (Player.get_by_id(BIJAN).team, Player.get_by_id(BIJAN).injury_status) == (None, None)


def test_a_short_list_from_espn_takes_nobody_off_his_team(sources, monkeypatch):
    sources.run("nfl_week")
    monkeypatch.setattr(nfl_week, "FEWEST_PLAYERS", 500)
    with pytest.raises(AssertionError, match="can't be all of them"):
        sources.run("nfl_week")
    assert Player.get_by_id(BIJAN).team == "ATL"


def test_a_stat_taken_back(sources):
    sources.run("nfl_stats")
    assert PlayerWeek.select().count() == 3
    file = "stats_player/stats_player_week_2026"
    sources.files[file] = [stats("00-M", "KC", "QB", passing_yards="301"), sources.files[file][1]]
    assert sources.run("nfl_stats") == 2
    assert {(w.player_id, *w.line.values()) for w in PlayerWeek.select()} == {(MAHOMES, 301), (BIJAN, 90)}


def test_one_who_played_stays_with_the_team_he_played_for(sources):
    """Though no roster of the week names him, and ESPN has him elsewhere by Tuesday."""
    sources.week, sources.lines[BIJAN, 15] = 15, {"24": 70}
    rosters = sources.files["weekly_rosters/roster_weekly_2026"]
    sources.files["weekly_rosters/roster_weekly_2026"] = [row for row in rosters if row["gsis_id"] != "00-B"]
    sources.run("nfl_week")
    sources.run("nfl_stats")
    sources.listed[BIJAN], sources.lines[BIJAN, 15] = ("Bijan Robinson", 2, 12, "ACTIVE"), {"24": 75}
    sources.run("nfl_week")
    mine = report(BIJAN, 15)
    assert (mine.roster_status, mine.team, mine.espn_line) == (None, "ATL", {"rush_yds": 75})


def test_a_team_espn_gave_while_the_season_was_read_stands(sources, monkeypatch):
    sources.run("nfl_week")
    read = nfl_store.stored_lines(2026)
    sources.listed[BIJAN] = ("Bijan Robinson", 2, 12, "ACTIVE")
    sources.run("nfl_week")
    monkeypatch.setattr(nfl_store, "stored_lines", lambda season: read)
    sources.run("nfl_stats")
    assert (read[BIJAN, 2026, 16][0], report(BIJAN, 16).team) == ("ATL", "KC")


def test_what_is_said_of_nobody_any_more_goes(sources):
    sources.run("nfl_week")
    sources.run("nfl_stats")
    assert (report(MAHOMES, 16).roster_status, report(KELCE, 16).roster_status) == ("ACT", "RES")
    file = "weekly_rosters/roster_weekly_2026"
    sources.files[file] = [row for row in sources.files[file] if str(row["week"]) != "16"]
    assert sources.run("nfl_stats") == 2
    assert report(MAHOMES, 16).roster_status is None
    kelce = report(KELCE, 16)               # ESPN projects him still
    assert (kelce.roster_status, kelce.team, kelce.espn_line) == (None, "KC", {"rec": 6})
    assert report(KELCE, 15).roster_status == "ACT" and sources.run("nfl_stats") == 0


def test_a_past_season_asked_for_has_espn_s_lines_too(sources):
    sources.run("nfl_stats")
    assert report(KELCE, 15).espn_line is None
    sources.run("nfl_stats", seasons=[2026])
    assert (report(KELCE, 15).espn_line, report(MAHOMES, 15).espn_line) == ({"rec": 5}, {})


def test_a_file_missing_after_the_season_began_fails_the_run(sources):
    del sources.files["injuries/injuries_2026"]
    with pytest.raises(AssertionError, match="injuries/injuries_2026"):
        sources.run("nfl_stats")


def test_a_season_to_come_has_its_schedule_and_no_more(sources):
    sources.files = {"players/players": PEOPLE, "schedules/games": [game(2, 1, "ATL", "KC")]}
    sources.run("nfl_stats")
    assert (Game.select().count(), PlayerWeek.select().count(), WeekReport.select().count()) == (1, 0, 0)


def test_rows_are_written_in_the_order_of_their_key(sources, monkeypatch):
    """Two runs that hold the same rows in two orders would each wait for the other's: a row left alone is locked too."""
    sent = []
    execute = type(db).execute
    monkeypatch.setattr(type(db), "execute", lambda self, query, *a, **k: (sent.append(query), execute(self, query, *a, **k))[1])
    monkeypatch.setattr(nfl_store, "BATCH", 2)
    rows = [{"player_id": p, "season": 2026, "week": w, "team": "KC", "position": "TE", "espn_line": {"rec": 1}}
            for p, w in ((KELCE, 16), (BIJAN, 16), (KELCE, 15), (MAHOMES, 16))]
    assert nfl_store._upsert(WeekReport, rows, nfl_store._take("espn_line")) == 4
    keys = [(row["player_id"], row["week"]) for query in sent if hasattr(query, "_insert") for row in query._insert]
    assert keys == sorted(keys) and len(keys) == 4
