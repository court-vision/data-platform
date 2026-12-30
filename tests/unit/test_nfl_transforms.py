"""Football's facts from the sources' rows (pipelines/transformers/nfl.py), and how nflverse's files are read."""

import gzip
from datetime import datetime, timezone

import pytest

from cv_core.sports.nfl import STATS, defense_id
from pipelines.extractors.nflverse import NflverseExtractor, NotPublished, read_rows
from pipelines.transformers import nfl

pytestmark = pytest.mark.unit

BIJAN, MAHOMES, KELCE, BUTKER, ROOKIE = 4430807, 3139477, 15847, 3055899, 5000001
PEOPLE = [
    {"gsis_id": "00-B", "pfr_id": "RobiBi01", "espn_id": str(BIJAN), "display_name": "Bijan Robinson", "position": "RB",
     "birth_date": "2002-01-30", "rookie_season": "2023", "draft_pick": "8", "headshot": "https://x/b.png"},
    {"gsis_id": "00-M", "pfr_id": "MahoPa00", "espn_id": str(MAHOMES), "display_name": "Patrick Mahomes", "position": "QB",
     "birth_date": "1995-09-17", "rookie_season": "2017", "draft_pick": "10", "headshot": ""},
    {"gsis_id": "00-K", "pfr_id": "KelcTr00", "espn_id": str(KELCE), "display_name": "Travis Kelce", "position": "TE", "draft_pick": "NA"},
    {"gsis_id": "00-G", "pfr_id": "Guard01", "espn_id": "77", "display_name": "A Guard", "position": "G"},
    {"gsis_id": "00-N", "pfr_id": "None01", "espn_id": "", "display_name": "Not At ESPN", "position": "WR"},
]


def game(espn: int, week: int, home: str, away: str, score=("", ""), **more) -> dict:
    return {"season": "2026", "week": str(week), "game_type": "REG", "gameday": "2026-12-20", "gametime": "13:00", "home_team": home,
            "away_team": away, "home_score": score[0], "away_score": score[1], "espn": str(espn), "spread_line": "2.5", "total_line": "47",
            "roof": "outdoors", "home_qb_id": "", "away_qb_id": "", **more}


def roster(gsis: str, team: str, position: str, status: str = "ACT", week: int = 15, **more) -> dict:
    return {"season": "2026", "week": str(week), "game_type": "REG", "team": team, "position": position, "status": status, "gsis_id": gsis,
            "espn_id": "", "yahoo_id": "", "full_name": "", **more}


def stats(gsis: str, team: str, position: str, week: int = 15, **more) -> dict:
    return {"player_id": gsis, "season": "2026", "week": str(week), "season_type": "REG", "team": team, "position": position, **more}


GAMES = [game(1, 15, "KC", "ATL", ("30", "20"), home_qb_id="00-M"), game(2, 16, "WAS", "LA")]
SLATE = nfl.Slate(nfl.games_from_nflverse(GAMES, [2026]))
IDS = nfl.Ids.of(PEOPLE)
PLAYERS = nfl.players_from_nflverse(PEOPLE, [], IDS)


class TestWords:
    def test_every_key_of_a_line_is_the_sport_s_own(self):
        for keys in (nfl.NFLVERSE_STATS, nfl.NFLVERSE_MISSES, nfl.NFLVERSE_DEFENSE_STATS, nfl.ESPN_STATS, nfl.ESPN_DEFENSE_STATS):
            assert set(keys) <= set(STATS)
        assert set(nfl.ESPN_STATS) == {*nfl.NFLVERSE_STATS, *nfl.NFLVERSE_MISSES}

    def test_both_sources_name_a_team_as_espn_does_today(self):
        assert [nfl.team_code(t) for t in ("WAS", "LA", "STL", "SD", "OAK", "KC", "", None)] == ["WSH", "LAR", "LAR", "LAC", "LV", "KC", None, None]
        assert len(nfl.ESPN_TEAMS) == 32 and nfl.defense_id("KC") == defense_id(12) == -16012


class TestPlayers:
    def test_only_a_lineup_s_positions_that_espn_knows(self):
        assert {p["id"] for p in PLAYERS} == {BIJAN, MAHOMES, KELCE}
        bijan, = (p for p in PLAYERS if p["id"] == BIJAN)
        assert (bijan["draft_pick"], bijan["rookie_season"], bijan["name_normalized"], bijan["team"]) == (8, 2023, "bijan robinson", None)

    def test_a_rookie_the_players_file_hasn_t_got_comes_from_his_roster(self):
        rosters = [roster("00-R", "KC", "WR", espn_id=str(ROOKIE), yahoo_id="41000.0", full_name="New Man")]
        ids = nfl.Ids.of(PEOPLE, rosters)
        rookie, = (p for p in nfl.players_from_nflverse(PEOPLE, rosters, ids) if p["id"] == ROOKIE)
        assert (rookie["name"], rookie["position"], rookie["gsis_id"], rookie["yahoo_id"]) == ("New Man", "WR", "00-R", "41000")

    def test_espn_says_where_he_is_and_how(self):
        listed = [{"id": BIJAN, "fullName": "Bijan Robinson", "defaultPositionId": 2, "proTeamId": 1, "injuryStatus": "QUESTIONABLE"},
                  {"id": 5, "fullName": "No Team", "defaultPositionId": 3, "proTeamId": 0}, {"id": 6, "fullName": "A Punter", "defaultPositionId": 7}]
        assert [(p["id"], p["position"], p["team"], p["injury_status"]) for p in nfl.players_from_espn(listed)] == [
            (BIJAN, "RB", "ATL", "QUESTIONABLE"), (5, "WR", None, None)]


class TestGames:
    def test_a_game_is_final_once_it_has_a_score(self):
        done, ahead = nfl.games_from_nflverse(GAMES + [game(3, 19, "KC", "LV", game_type="WC")], [2026])
        assert (done["status"], done["home_score"], done["spread"], ahead["status"], ahead["home_score"]) == (3, 30, 2.5, 1, None)
        assert done["kickoff_at"] == datetime(2026, 12, 20, 18, tzinfo=timezone.utc)
        assert (ahead["home_team"], ahead["away_team"]) == ("WSH", "LAR")

    def test_espn_s_schedule(self):
        now = datetime(2026, 12, 20, 19, tzinfo=timezone.utc)

        def at(hour: int, day: int = 20) -> int:
            return int(datetime(2026, 12, day, hour, 1, tzinfo=timezone.utc).timestamp() * 1000)

        def of(game_id: int, date: int, **more) -> dict:
            return {"id": game_id, "date": date, "homeProTeamId": 12, "awayProTeamId": 1, "statsOfficial": False, **more}

        teams = [{"id": 12, "name": "Chiefs", "proGamesByScoringPeriod": {
            "15": [of(1, at(1, 14), statsOfficial=True)], "16": [of(2, at(18))], "17": [of(3, at(21))], "18": [of(4, at(8, 27), startTimeTBD=True)]}}]
        games = nfl.games_from_espn(teams * 2, 2026, now)
        assert [(g["id"], g["week"], g["status"]) for g in games] == [(1, 15, 3), (2, 16, 2), (3, 17, 1), (4, 18, 1)]
        assert games[3]["kickoff_at"] == datetime(2026, 12, 27, 18, tzinfo=timezone.utc)     # one o'clock Eastern until it has an hour


class TestWhatTheyDid:
    def test_a_row_for_a_snap_or_a_stat_and_none_for_neither(self):
        lines = [stats("00-B", "ATL", "RB", carries="20", rushing_yards="101", rushing_tds="1", fumbles_lost_total="0", receptions="NA"),
                 stats("00-G", "ATL", "G", fumble_recovery_tds="1"), stats("00-M", "KC", "QB", week=19, attempts="30")]
        snaps = [{"season": "2026", "week": "15", "game_type": "REG", "pfr_player_id": pfr, "team": "KC", "position": "", "offense_snaps": o,
                  "offense_pct": share, "st_snaps": st} for pfr, o, share, st in (("KelcTr00", "50", "0.81", "0"), ("MahoPa00", "0", "0", "0"))]
        rows = {r["player_id"]: r for r in nfl.player_weeks(lines, snaps, [], PLAYERS, SLATE, IDS)}
        assert set(rows) == {BIJAN, KELCE}
        assert rows[BIJAN]["line"] == {"rush_att": 20, "rush_yds": 101, "rush_td": 1}
        assert (rows[BIJAN]["opponent"], rows[BIJAN]["game_id"], rows[BIJAN]["final"], rows[BIJAN]["snap_share"]) == ("KC", 1, True, None)
        assert (rows[KELCE]["line"], rows[KELCE]["snap_share"]) == ({}, 0.81)

    def test_a_blocked_kick_is_a_miss(self):
        kicker = [{"gsis_id": "00-H", "pfr_id": "", "espn_id": str(BUTKER), "display_name": "Harrison Butker", "position": "K"}]
        ids = nfl.Ids.of(kicker)
        line = stats("00-H", "KC", "K", fg_att="4", fg_made="2", fg_made_20_29="1", fg_made_60_="1", pat_att="3", pat_made="3")
        row, = nfl.player_weeks([line], [], [], nfl.players_from_nflverse(kicker, [], ids), SLATE, ids)
        assert row["line"] == {"fg_0_39": 1, "fg_50": 1, "fg_miss": 2, "pat": 3}

    def test_a_defense_is_counted_as_espn_does(self):
        def team(code: str, **more) -> dict:
            return {"season": "2026", "week": "15", "season_type": "REG", "team": code, "passing_yards": "200", "rushing_yards": "100",
                    "sack_yards_lost": "-15", **more}

        # Kansas City: a punt returned, and a fumble run in by a lineman of the offense. Atlanta: an interception and a safety.
        rows = nfl.defense_weeks(
            [team("KC", def_sacks="3.0", special_teams_tds="1", fumble_recovery_tds="1"), team("ATL", def_tds="1", def_safeties="1")],
            [stats("00-G", "KC", "G", fumble_recovery_tds="1"), stats("00-X", "ATL", "LB", fumble_recovery_tds="1")], SLATE)
        kc, atl = (r["line"] for r in rows)
        assert [r["player_id"] for r in rows] == [defense_id(12), defense_id(1)]
        assert kc == {"def_sack": 3, "def_td": 1, "pts_allowed": 20 - 6 - 2, "yds_allowed": 285}
        assert (atl["def_td"], atl["pts_allowed"]) == (1, 30)


class TestWhatWasKnown:
    def reports(self, rosters, injuries=(), charts=None, lines=None, weeks=()):
        rows = nfl.week_reports(rosters, injuries, charts or {}, GAMES, lines or {}, SLATE, IDS, weeks)
        return {(r["player_id"], r["week"]): r for r in rows}

    def test_the_report_the_chart_and_espn_s_line_are_one_row(self):
        hurt = {"season": "2026", "week": "15", "game_type": "REG", "gsis_id": "00-B", "report_status": "Questionable",
                "practice_status": "Limited Participation in Practice", "report_primary_injury": "Knee", "practice_primary_injury": ""}
        rows = self.reports([roster("00-B", "ATL", "RB"), roster("00-M", "KC", "QB")], [hurt], {(BIJAN, 2026, 15): 1},
                            {(BIJAN, 2026, 15): ("ATL", "RB", {"rush_yds": 80.5}), (MAHOMES, 2026, 16): ("KC", "QB", {"pass_yds": 250})})
        row = rows[BIJAN, 15]
        assert (row["roster_status"], row["depth_rank"], row["report_status"], row["practice"], row["injury"]) == ("ACT", 1, "Questionable", "limited", "Knee")
        assert (row["espn_line"], row["starter"], rows[MAHOMES, 15]["starter"]) == ({"rush_yds": 80.5}, None, True)
        assert (MAHOMES, 16) not in rows                            # his team has that week off

    def test_a_player_let_go_only_when_something_else_is_known(self):
        rosters = [roster("00-B", "ATL", "RB", "CUT"), roster("00-K", "KC", "TE", "CUT")]
        assert self.reports(rosters) == {}
        rows = self.reports(rosters, lines={(BIJAN, 2026, 15): ("ATL", "RB", {"rush_yds": 9}), (KELCE, 2026, 15): ("KC", "TE", {})})
        assert set(rows) == {(BIJAN, 15)}

    def test_a_practice_squad_is_said_to_be_one(self):
        rows = self.reports([roster("00-B", "ATL", "RB", "DEV")], lines={(BIJAN, 2026, 15): ("ATL", "RB", {})})
        assert (rows[BIJAN, 15]["roster_status"], rows[BIJAN, 15]["espn_line"]) == ("DEV", {})

    def test_a_player_moved_in_the_week_goes_with_the_team_he_played_for(self):
        rosters = [roster("00-B", "KC", "RB", "RES"), roster("00-B", "ATL", "RB", "ACT")]
        assert self.reports(rosters)[BIJAN, 15]["team"] == "ATL"
        assert self.reports(rosters, weeks=[{"player_id": BIJAN, "season": 2026, "week": 15, "team": "KC"}])[BIJAN, 15]["team"] == "KC"

    def test_a_day_s_chart_speaks_for_the_games_after_it_until_the_next(self):
        def chart(day: str, gsis: str, rank: int, team: str = "KC") -> dict:
            return {"dt": f"2026-12-{day}T09:00:00Z", "team": team, "gsis_id": gsis, "pos_abb": "TE", "pos_rank": str(rank)}

        rows = [chart("18", "00-K", 2), chart("18", "00-M", 1), chart("20", "00-K", 1), chart("20", "00-K", 3), chart("21", "00-K", 4)]
        assert nfl.daily_charts(rows, 2026, SLATE, IDS) == {(KELCE, 2026, 15): 1}

    def test_espn_s_line_of_each_week(self):
        def split(week: int, line: dict, **more) -> dict:
            return {"statSourceId": 1, "statSplitTypeId": 1, "seasonId": 2026, "scoringPeriodId": week, "proTeamId": 12, "stats": line, **more}

        kelce = {"id": KELCE, "defaultPositionId": 4, "proTeamId": 12, "stats": [
            split(15, {"53": 5.5, "42": 60, "101": 0.01, "102": 0.02}), split(16, {}), split(15, {"53": 9}, statSourceId=0), split(15, {"53": 9}, seasonId=2025)]}
        chiefs = {"id": -16012, "defaultPositionId": 16, "proTeamId": 12, "stats": [split(15, {"99": 2.5, "103": 0.1, "105": 0.2, "120": 21, "53": 0})]}
        assert nfl.espn_lines([kelce, chiefs], 2026) == {
            (KELCE, 2026, 15): ("KC", "TE", {"rec": 5.5, "rec_yds": 60, "ret_td": 0.03}), (KELCE, 2026, 16): ("KC", "TE", {}),
            (-16012, 2026, 15): ("KC", "D/ST", {"def_sack": 2.5, "def_td": 0.2, "pts_allowed": 21})}


class TestTheFiles:
    TEXT = 'a,b,c\n1,"x, y",3\n4,,6\n'.encode()

    @pytest.mark.parametrize("content", [TEXT, gzip.compress(TEXT)], ids=["plain", "packed"])
    def test_packed_or_not_the_columns_asked_for_that_are_there(self, content):
        assert list(read_rows(content, ("b", "c", "gone"))) == [{"b": "x, y", "c": "3"}, {"b": "", "c": "6"}]

    def test_an_old_file_that_is_only_there_unpacked_and_one_that_isn_t(self, monkeypatch):
        there = {"injuries/injuries_2012.csv": self.TEXT}
        source = NflverseExtractor()
        monkeypatch.setattr(source, "fetch", there.get)
        assert len(list(source.rows("injuries/injuries_2012", ("a",)))) == 2
        with pytest.raises(NotPublished):
            source.rows("injuries/injuries_2027", ("a",))
