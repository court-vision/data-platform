"""The NBA's play-by-play actions in Court Vision's words (services/facts/transformers/plays.py)."""

from datetime import datetime, timezone

import pytest

from services.facts.transformers.plays import PLAY_FIELDS, game_over, period_name, play_from_action, plays_from_actions
from tests.plays_file import BOARD, CASTLE, DUNK, END, FLAGG, MISS, TIP, WEMBY, action

pytestmark = pytest.mark.unit


def test_a_basket_says_who_what_and_the_score_after_it():
    assert play_from_action(DUNK) == {
        "play_id": 7, "position": 70_000, "period": 1, "clock": "PT11M42.00S", "kind": "2pt", "team": "SAS",
        "player_id": WEMBY, "player": "V. Wembanyama", "words": "makes alley-oop dunk",
        "note": "2 pts, S. Castle assist", "made": True, "points": 2, "home_score": 2, "away_score": 0,
        "players": [WEMBY, CASTLE], "happened_at": datetime(2026, 12, 20, 20, 11, 29, 641000, tzinfo=timezone.utc),
    }


def test_a_play_has_the_fields_the_store_keeps():
    assert tuple(sorted(play_from_action(TIP))) == tuple(sorted(PLAY_FIELDS))


@pytest.mark.parametrize("it,words,note", [
    (MISS, "misses 26-ft pull-up three", None),
    (action(1, "3pt", "Jump Shot", FLAGG, shotResult="Made", pointsTotal=3, description="C. Flagg 25' 3PT  (3 PTS)"),
     "makes 25-ft three", "3 pts"),
    (action(1, "2pt", "Jump Shot", WEMBY, shotResult="Missed", descriptor="step back",
            description="MISS V. Wembanyama 14' step back Shot"), "misses 14-ft step-back jumper", None),
    (action(1, "2pt", "Hook", WEMBY, shotResult="Missed", descriptor="turnaround"), "misses turnaround hook shot", None),
    (action(1, "heave", "jumpshot", CASTLE, shotDistance=53.552, description="SAS Heave"), "misses 54-ft heave", None),
    (action(1, "freethrow", "1 of 2", WEMBY, shotResult="Made", pointsTotal=7), "makes free throw 1 of 2", "7 pts"),
    (action(1, "freethrow", "1 of 1", WEMBY, shotResult="Missed"), "misses free throw", None),
    (action(1, "freethrow", "1 of 1", WEMBY, shotResult="Made", descriptor="technical", pointsTotal=7),
     "makes technical free throw", "7 pts"),
    (BOARD, "defensive rebound", "1 reb"),
    (action(1, "rebound", "offensive", teamTricode="SAS", personId=0), "team offensive rebound", None),
    (action(1, "steal", "", CASTLE, description="S. Castle STEAL (2 STL)"), "steal", "2 stl"),
    (action(1, "block", "", WEMBY, description="V. Wembanyama BLOCK (4 BLK)"), "block", "4 blk"),
    (action(1, "turnover", "out-of-bounds", CASTLE, descriptor="bad pass", turnoverTotal=1),
     "turnover, bad pass out of bounds", "1 tov"),
    (action(1, "turnover", "shot clock", teamTricode="SAS"), "team turnover, shot clock", None),
    (action(1, "foul", "personal", FLAGG, descriptor="shooting", foulPersonalTotal=2, foulDrawnPlayerName="Wembanyama"),
     "shooting foul", "2 pf, drawn by Wembanyama"),
    (action(1, "foul", "personal", FLAGG, foulPersonalTotal=1), "personal foul", "1 pf"),
    (action(1, "foul", "offensive", FLAGG, descriptor="charge", foulPersonalTotal=1), "offensive foul, charge", "1 pf"),
    (action(1, "foul", "technical", FLAGG, descriptor="technical", foulPersonalTotal=1), "technical foul", None),
    (action(1, "violation", "kicked ball", FLAGG), "kicked ball violation", None),
    (action(1, "substitution", "in", CASTLE), "checks in", None),
    (action(1, "substitution", "out", CASTLE), "checks out", None),
    (action(1, "timeout", "full", teamTricode="SAS"), "timeout", None),
    (action(1, "timeout", "challenge", teamTricode="SAS"), "coach's challenge", None),
    (action(1, "jumpball", "recovered", CASTLE,
            description="Jump Ball V. Wembanyama vs. D. Lively II: Tip to S. Castle"),
     "gets the tip", "V. Wembanyama vs. D. Lively II"),
    (TIP, "start of the 1st quarter", None),
    (action(1, "period", "end", period=6), "end of the 2nd overtime", None),
    (END, "final", None),
])
def test_the_words(it, words, note):
    play = play_from_action(it)

    assert (play["words"], play["note"]) == (words, note)


def test_a_missed_shot_scores_nothing_and_a_rebound_is_neither_made_nor_missed():
    miss, board = play_from_action(MISS), play_from_action(BOARD)

    assert (miss["made"], miss["points"]) == (False, 0)
    assert (board["made"], board["points"]) == (None, 0)


def test_a_teams_play_has_no_player():
    play = play_from_action(action(1, "rebound", "offensive", teamTricode="SAS", personId=0, playerNameI=""))

    assert (play["team"], play["player_id"], play["player"], play["players"]) == ("SAS", None, None, [])


def test_a_kind_the_league_adds_later_keeps_its_own_words():
    play = play_from_action(action(1, "ejection", "", FLAGG, description="C. Flagg Ejected: second technical"))

    assert (play["kind"], play["words"]) == ("ejection", "Ejected: second technical")
    assert play_from_action(action(1, "stoppage", "out-of-bounds"))["words"] == "out of bounds stoppage"


def test_plays_come_in_the_games_order_not_their_numbers():
    late_entry = action(400, "steal", "", CASTLE, order=80_000)

    assert [p["play_id"] for p in plays_from_actions([BOARD, late_entry, MISS, DUNK, TIP])] == [2, 7, 400, 9, 10]


def test_an_action_with_no_number_or_no_place_is_left_out():
    assert plays_from_actions([{**DUNK, "actionNumber": None}, {**DUNK, "orderNumber": None}]) == []


def test_the_game_is_over_when_the_league_says_so():
    assert game_over(plays_from_actions([TIP, END]))
    assert not game_over(plays_from_actions([TIP, action(3, "period", "end", period=4)]))


@pytest.mark.parametrize("period,name", [
    (1, "the 1st quarter"), (4, "the 4th quarter"), (5, "overtime"), (6, "the 2nd overtime"), (8, "the 4th overtime")])
def test_period_names(period, name):
    assert period_name(period) == name
