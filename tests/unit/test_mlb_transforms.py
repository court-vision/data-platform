"""Baseball's facts from ESPN's rows (services/facts/transformers/mlb.py)."""

from datetime import date, datetime, timedelta, timezone

import pytest

from cv_core.db.models.mlb.games import FINAL, OFF, ON, TO_COME
from services.facts.transformers import mlb

pytestmark = pytest.mark.unit

OHTANI, SKUBAL = 39832, 42409
LAD, DET = 19, 6
FIRST_PITCH = datetime(2026, 6, 2, 2, 10, tzinfo=timezone.utc)      # 10:10 PM on June 1 in New York


def espn_game(game_id: int, at: datetime = FIRST_PITCH, period: int = 69, home: int = LAD, away: int = DET, **more) -> dict:
    return {"id": game_id, "date": int(at.timestamp() * 1000), "scoringPeriodId": period, "homeProTeamId": home, "awayProTeamId": away,
            "startTimeTBD": False, "validForLocking": True, "statsOfficial": False, **more}


def pro_teams(*games: dict) -> list[dict]:
    """ESPN's teams, each game on both lists."""
    return [{"id": team, "proGamesByScoringPeriod": {str(g["scoringPeriodId"]): [g] for g in games}} for team in (LAD, DET)]


def split(source: int, kind: int, stats: dict, season: int = 2026, game_id: int = 0, team: int = LAD) -> dict:
    return {"statSourceId": source, "statSplitTypeId": kind, "seasonId": season, "externalId": str(game_id or season), "proTeamId": team, "stats": stats}


def player(player_id: int, *stats: dict, position: int = 10, team: int = LAD, **more) -> dict:
    return {"id": player_id, "fullName": f"Player {player_id}", "defaultPositionId": position, "proTeamId": team, "injuryStatus": "ACTIVE",
            "eligibleSlots": [12, 11, 16, 17], "stats": list(stats), **more}


def stored(game: dict, now: datetime, stood=None, played=False, sat_out=0) -> dict:
    row, = mlb.games(mlb.schedule(pro_teams(game)), 2026, now, {1: stood} if stood is not None else {}, {1} if played else set(), {1: sat_out})
    return row


def status(now: datetime, stood=None, played=False, sat_out=0, **game) -> int:
    return stored(espn_game(1, **game), now, stood, played, sat_out)["status"]


class TestGames:
    def test_a_late_game_is_of_the_day_it_begins_on_in_the_east(self):
        assert stored(espn_game(1), FIRST_PITCH - timedelta(days=1)) == {
            "id": 1, "season": 2026, "scoring_period": 69, "day": date(2026, 6, 1), "starts_at": FIRST_PITCH,
            "home_team": "LAD", "away_team": "DET", "status": TO_COME}

    def test_a_game_that_is_not_between_two_teams_is_left_out(self):
        assert mlb.schedule(pro_teams(espn_game(1, home=31), espn_game(2, date=None))) == {}

    def test_it_is_over_when_somebody_has_a_line_and_it_began_a_while_ago(self):
        assert status(FIRST_PITCH - timedelta(minutes=1)) == TO_COME
        assert status(FIRST_PITCH) == ON
        assert status(FIRST_PITCH + timedelta(hours=2), played=True, sat_out=150) == ON
        assert status(FIRST_PITCH + timedelta(hours=6), played=True, sat_out=150) == FINAL

    def test_it_was_not_played_when_a_day_later_both_teams_sat_out(self):
        assert status(FIRST_PITCH + timedelta(hours=23), sat_out=200) == ON
        assert status(FIRST_PITCH + timedelta(hours=24), sat_out=200) == OFF
        # ESPN's last games of each player have moved on, and it says nothing of this one any more
        assert status(FIRST_PITCH + timedelta(days=9), stood=OFF) == OFF
        assert status(FIRST_PITCH + timedelta(days=9), stood=OFF, played=True) == FINAL

    def test_after_days_we_missed_a_game_nobody_has_a_line_of_is_not_called_off(self):
        assert status(FIRST_PITCH + timedelta(days=9), stood=TO_COME) == ON
        # somebody who has left the team since still brings his old games
        assert status(FIRST_PITCH + timedelta(days=9), stood=TO_COME, sat_out=3) == ON

    def test_one_espn_has_put_off_is_off_unless_it_was_played(self):
        assert status(FIRST_PITCH - timedelta(hours=1), validForLocking=False) == OFF
        assert status(FIRST_PITCH + timedelta(days=1), validForLocking=False, played=True) == FINAL
        assert status(FIRST_PITCH - timedelta(hours=1), stood=OFF) == TO_COME      # it has a new date, and is to come again

    def test_without_an_hour_it_has_none_and_is_not_over_by_a_made_up_one(self):
        made_up = datetime(2026, 9, 27, 7, 1, tzinfo=timezone.utc)
        game, afternoon = espn_game(1, made_up, startTimeTBD=True), made_up + timedelta(hours=12)
        row = stored(game, afternoon)
        assert (row["starts_at"], row["day"], row["status"]) == (None, date(2026, 9, 27), TO_COME)
        assert stored(game, afternoon, played=True)["status"] == ON
        assert stored(game, made_up + timedelta(hours=30), played=True)["status"] == FINAL


def test_how_many_sat_out_a_game():
    assert mlb.sat_out([{"game_id": 1, "line": {}}, {"game_id": 1, "line": {"g": 1}}, {"game_id": 1, "line": {}}, {"game_id": 2, "line": {"g": 1}}]) == {1: 2}


class TestPlayers:
    def test_who_he_is_and_how_he_is_today(self):
        listed = [player(OHTANI), player(SKUBAL, position=1, team=0, injuryStatus=None), player(3, position=0), player(4, fullName=" ")]
        ohtani, skubal = mlb.players(listed)
        assert ohtani == {"id": OHTANI, "name": "Player 39832", "name_normalized": "player 39832", "position": "DH",
                          "eligible_slots": [11, 12, 16, 17], "team": "LAD", "injury_status": "ACTIVE"}
        assert (skubal["position"], skubal["team"], skubal["injury_status"]) == ("SP", None, None)


class TestLines:
    SCHEDULE = mlb.schedule(pro_teams(espn_game(1), espn_game(2, FIRST_PITCH + timedelta(days=1), 70)))

    def test_he_can_hit_and_pitch_in_one_game(self):
        both = split(0, 5, {"81": 1.0, "0": 4.0, "1": 2.0, "5": 1.0, "2": 0.5, "33": 1.0, "34": 18.0, "48": 10.0, "47": 0.0}, game_id=1)
        row, = mlb.player_games([player(OHTANI, both)], 2026, self.SCHEDULE)
        assert (row["player_id"], row["game_id"], row["day"], row["team"]) == (OHTANI, 1, date(2026, 6, 1), "LAD")
        assert {key: row["line"][key] for key in ("g", "ab", "h", "hr", "gs", "outs", "k")} == {"g": 1, "ab": 4, "h": 2, "hr": 1, "gs": 1, "outs": 18, "k": 10}
        assert not {"avg", "era"} & set(row["line"])            # a rate is worked out, never kept

    def test_his_team_is_the_one_he_played_it_for(self):
        row, = mlb.player_games([player(SKUBAL, split(0, 5, {"32": 1.0}, game_id=1, team=DET), team=LAD)], 2026, self.SCHEDULE)
        assert row["team"] == "DET"

    def test_only_games_of_the_season_that_are_on_the_schedule(self):
        sat_out, last_year, unknown = split(0, 5, {}, game_id=2), split(0, 5, {"81": 1.0}, season=2025, game_id=1), split(0, 5, {"81": 1.0}, game_id=9)
        rows = mlb.player_games([player(OHTANI, sat_out, last_year, unknown, split(1, 0, {"81": 100.0}))], 2026, self.SCHEDULE)
        assert [(row["game_id"], row["line"]) for row in rows] == [(2, {})]

    def test_what_espn_expects_of_him(self):
        listed = [player(OHTANI, split(1, 0, {"81": 57.0004, "23": 20.12345, "21": 0.0}), split(1, 0, {"81": 1.0}, season=2025)), player(SKUBAL)]
        assert mlb.projections(listed, 2026) == {OHTANI: {"g": 57, "sb": 20.123}, SKUBAL: {}}


def test_whom_espn_says_to_draft():
    lists = {"STANDARD": {"rank": 4, "auctionValue": 58}, "ROTO": {"rank": 9, "auctionValue": 41}}
    ranked, unranked = player(SKUBAL, draftRanksByRankType=lists, ownership={"averageDraftPosition": 11.6407}), player(OHTANI)
    nobody_takes_him = player(7, draftRanksByRankType={"STANDARD": {"rank": 1400, "auctionValue": 0}}, ownership={"averageDraftPosition": 260.0})
    nothing = dict.fromkeys(("overall_rank", "auction_value", "roto_rank", "roto_auction_value", "adp"))
    assert mlb.draft_market([ranked, unranked, nobody_takes_him]) == {
        SKUBAL: {"overall_rank": 4, "auction_value": 58, "roto_rank": 9, "roto_auction_value": 41, "adp": 11.6},
        OHTANI: nothing, 7: {**nothing, "overall_rank": 1400, "auction_value": 0}}


def test_who_espn_says_starts():
    detail = {"1": {"starterStatus": "PROBABLE", "lineupOrder": None}, "2": {"starterStatus": None, "lineupOrder": 1}, "3": {"starterStatus": None}}
    assert mlb.starters([player(SKUBAL, proGamePlayerDetail=detail), player(OHTANI)]) == {SKUBAL: {1: ("PROBABLE", None), 2: (None, 1)}, OHTANI: {}}
