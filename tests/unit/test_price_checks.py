"""
services.checks.price_checks: when a board, or tonight's prices, count as short, and that both of the service's processes
declare the same metrics. That they are called where the prices are written: the integration tests of both.
"""

import subprocess
import sys
from datetime import date

import pytest
from metrics_client import recording

from cv_core.db.models.nba.daily_rankings import BOARD_CATEGORIES, BOARD_POINTS, SOURCE_CV, SOURCE_ESPN
from services.checks import price_checks
from services.clients.engine_client import Price, PricedNight
from services.facts.night_prices import ToPrice

pytestmark = pytest.mark.unit

NIGHT = date(2026, 12, 26)
TEAMS = ("DEN", "SAS")
SQUADS = {team: tuple(range(first, first + 17)) for team, first in zip(TEAMS, (100, 200))}
ASKED = ToPrice(NIGHT, (*SQUADS["DEN"], *SQUADS["SAS"]), TEAMS)


@pytest.mark.parametrize("source, board, players, right", [
    (SOURCE_CV, BOARD_POINTS, 530, True), (SOURCE_CV, BOARD_CATEGORIES, 449, False),
    (SOURCE_ESPN, BOARD_POINTS, 390, True), (SOURCE_ESPN, BOARD_CATEGORIES, 0, False),
])
def test_a_board_is_short_by_what_its_source_has(source, board, players, right):
    with recording() as points:
        assert price_checks.board_stored(source, board, players) is right
    (point,) = points
    assert (point["metric"], point["subject"], point["value"]) == ("board.prices", f"{source} {board}", players)
    assert point["outcome"] == ("ok" if right else "failed") and ("why" in point) is not right


def priced(*players, teamless=()):
    """The night with these priced, on the teams they were asked for under."""
    team = {pid: name for name, squad in SQUADS.items() for pid in squad}
    night = PricedNight(available=True, prices=tuple(Price(pid, team[pid], 0.9, 30.0, {}) for pid in players),
                        teamless=tuple(teamless))
    with recording() as points:
        right = price_checks.night_priced(ASKED, night)
    (point,) = points
    assert (point["metric"], point["value"], point["outcome"]) == ("night.prices", len(players), "ok" if right else "failed")
    return point


def test_a_night_with_everyone_priced():
    point = priced(*ASKED.players)
    assert point["outcome"] == "ok" and "detail" not in point


def test_a_team_without_its_prices():
    point = priced(*SQUADS["DEN"])
    assert (point["outcome"], point["why"]) == ("failed", "a team is short of prices")
    assert point["detail"] == {"teams": ["SAS"], "players": list(SQUADS["SAS"])}


def test_a_team_the_morning_projected_nobody_for():
    with recording() as points:
        assert not price_checks.night_priced(ToPrice(NIGHT, SQUADS["DEN"], TEAMS), PricedNight(
            available=True, prices=tuple(Price(pid, "DEN", 0.9, 30.0, {}) for pid in SQUADS["DEN"])))
    assert points[0]["detail"] == {"teams": ["SAS"], "players": []}


def test_a_few_without_a_price_are_a_trade_and_many_are_not():
    """The most a team can be without and still have its ten: seven each, so fourteen."""
    few, many = [*SQUADS["DEN"][:5], *SQUADS["SAS"][:5]], [*SQUADS["DEN"][:6], *SQUADS["SAS"][:5]]
    point = priced(*(pid for pid in ASKED.players if pid not in few))
    assert point["outcome"] == "ok" and point["detail"]["players"] == few      # said, though nothing is wrong
    point = priced(*(pid for pid in ASKED.players if pid not in many))
    assert (point["outcome"], point["why"]) == ("failed", "players without a price")


def test_those_the_engine_had_no_team_for_are_without_a_price_like_any_other():
    many = [*SQUADS["DEN"][:6], *SQUADS["SAS"][:5]]
    point = priced(*(pid for pid in ASKED.players if pid not in many), teamless=many)
    assert (point["outcome"], point["why"]) == ("failed", "players without a price")


DECLARED = """
import sys, importlib, tests.conftest
from metrics_client import client
importlib.import_module(sys.argv[1])
print("DECLARED", *sorted(name for each in vars(client).values() if isinstance(each, client.Client) for name in each._known))
"""


def test_both_processes_say_they_measure_the_same():
    """The proxy goes by the last list it was told, so a metric that only one of them knew would be taken off when the
    other started."""
    asked = [subprocess.Popen([sys.executable, "-c", DECLARED, app], stdout=subprocess.PIPE, text=True)
             for app in ("main", "main_public")]
    private, public = ([line for line in process.communicate(timeout=60)[0].splitlines() if line.startswith("DECLARED")]
                       for process in asked)
    assert private == public and "board.prices" in private[0] and "night.prices" in private[0]
