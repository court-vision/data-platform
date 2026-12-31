"""
`pipelines.model_score`: which nights are over, which mornings to score them
on, and each player's average before a morning. The run itself is held against
Postgres in tests/integration/test_model_score_pipeline.py.
"""

from datetime import date

import pytest
from typestry import features

from pipelines.model_score import Averages, BoxLine, line_of, mornings_to_score, nights_over
from services.facts.projection_shapes import LINE_KEYS

pytestmark = pytest.mark.unit

WEMBY, OTHER = 1641705, 2
TODAY = date(2026, 12, 22)


def _line(day: date, player=WEMBY, team="SAS", game="0022600400", minutes=30.0, pts=24.0) -> BoxLine:
    return BoxLine(player_id=player, team=team, game_id=game, game_date=day, minutes=minutes,
                   stats=dict.fromkeys(LINE_KEYS, 1.0) | {"pts": pts})


def _dec(day: int) -> date:
    return date(2026, 12, day)


def test_a_night_is_who_played_and_which_teams():
    lines = [_line(_dec(20)), _line(_dec(20), player=OTHER, team="DEN")]
    nights, short = nights_over(lines, {_dec(20): {"0022600400"}}, frozenset(), TODAY)
    assert short == {} and list(nights) == [_dec(20)]
    assert nights[_dec(20)].teams == {"SAS", "DEN"} and nights[_dec(20)].had[WEMBY]["pts"] == 24.0
    assert nights[_dec(20)].had[WEMBY]["min"] == 30.0


def test_a_night_waits_for_the_batch_to_write_every_game():
    lines = [_line(_dec(21)), _line(_dec(21), player=OTHER, team="DEN", game="0022600401")]
    scheduled = {_dec(21): {"0022600400", "0022600401"}}
    # the second game has only what the live-stats run wrote at its final
    assert nights_over(lines, scheduled, frozenset({"0022600401"}), TODAY) == ({}, {_dec(21): 1})
    assert nights_over(lines[:1], scheduled, frozenset(), TODAY) == ({}, {_dec(21): 1})
    assert list(nights_over(lines, scheduled, frozenset(), TODAY)[0]) == [_dec(21)]


def test_a_night_still_short_days_later_is_scored_on_the_games_it_has():
    scheduled = {_dec(18): {"0022600400", "0022600401"}}
    nights, short = nights_over([_line(_dec(18))], scheduled, frozenset(), TODAY)
    assert short == {} and nights[_dec(18)].teams == {"SAS"}


def test_today_the_cup_final_and_a_game_nobody_has_are_no_nights():
    lines = [_line(TODAY), _line(_dec(15), game="0062600001")]
    assert nights_over(lines, {_dec(10): {"0022600300"}}, frozenset(), TODAY) == ({}, {})


def test_an_average_is_of_the_games_before_the_morning():
    averages = Averages([_line(_dec(5), pts=30.0, minutes=36.0), _line(_dec(1), pts=20.0), _line(_dec(3), pts=25.0),
                         _line(_dec(3), player=OTHER)])
    assert averages.before(_dec(1)) == {}
    before = averages.before(_dec(5))
    assert before[WEMBY]["games"] == 2 and before[WEMBY]["line"]["pts"] == 22.5
    after = averages.before(_dec(6))
    assert after[WEMBY]["games"] == 3 and after[WEMBY]["line"]["min"] == 32.0 and after[OTHER]["games"] == 1


def test_each_night_is_scored_on_its_own_morning_and_those_before_it():
    mornings = [_dec(1), _dec(8), _dec(10)]
    nights = [_dec(8), _dec(10), date(2026, 12, 29)]
    plan = mornings_to_score(mornings, nights, set(), date(2027, 1, 20), False)
    assert plan == {_dec(1): [7, 28], _dec(8): [0], _dec(10): [0]}


def test_a_scored_night_is_left_alone_but_for_the_last_few_and_a_forced_run():
    mornings, nights = [_dec(10), _dec(19), _dec(20)], [_dec(10), _dec(19), _dec(20)]
    scored = {(day, 0) for day in nights}
    assert mornings_to_score(mornings, nights, scored, TODAY, False) == {_dec(19): [0], _dec(20): [0]}
    assert mornings_to_score(mornings, nights, scored, date(2026, 12, 30), False) == {}
    assert list(mornings_to_score(mornings, nights, scored, date(2026, 12, 30), True)) == nights
    # one a failed morning left out is made up for
    assert mornings_to_score(mornings, nights, scored - {(_dec(10), 0)}, date(2026, 12, 30), False) == {_dec(10): [0]}


def test_a_line_is_sent_under_the_contracts_own_stat_names():
    """`line_of` builds it from `LINE_KEYS`, which a type checker can't follow."""
    line = line_of(30.0, dict.fromkeys(LINE_KEYS, 1.0))
    assert set(line) == features.StoredLine.__required_keys__ == features.StoredLine.__annotations__.keys()
