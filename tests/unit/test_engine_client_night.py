"""
`EngineClient.night`: what the engine says now of some players' games on one
day. What it answers is stored as a price said of that night, so it is about
the players asked for, on the night asked for, or nothing.
"""

import copy
import json
from datetime import date

import pytest
import responses
from structlog.testing import capture_logs
from typestry import features

from services.clients.engine_client import EngineClient, PricedNight
from services.facts.projection_shapes import LINE_KEYS

pytestmark = pytest.mark.unit

FEATURES = "http://features.railway.internal:8080"
NIGHT = date(2026, 12, 22)
WEMBY, CASTLE, WAIVED = 1641705, 1642264, 7
LINE = {key: 1.5 for key in LINE_KEYS}


def _night(chance: float) -> dict:
    return {"date": NIGHT.isoformat(), "opponent": "DEN", "status": None, "chance": chance, "minutes": 32.4,
            "line": LINE, "expected_line": {key: 1.5 * chance for key in LINE_KEYS}}


def _answer() -> dict:
    return {
        "state": {"version": 1766400000123, "as_of": "2026-12-22", "built_at": "2026-12-22T11:20:00Z",
                  "stored_run": None, "basis": "rerun", "morning": None},
        "players": [
            {"player_id": WEMBY, "team": "SAS", "nights": [_night(0.9)], "window": None},
            {"player_id": CASTLE, "team": "SAS", "nights": [_night(0.6)], "window": None},
            {"player_id": WAIVED, "absent": "no projection", "team": None, "nights": [], "window": None},
        ],
    }


def _priced(answer, status: int = 200) -> PricedNight:
    with responses.RequestsMock() as rsps:
        rsps.post(f"{FEATURES}{features.LINES.path}", json=answer, status=status)
        priced = EngineClient(FEATURES, "token").night(NIGHT, (WEMBY, CASTLE, WAIVED))
        assert json.loads(rsps.calls[0].request.body) == {
            "players": [WEMBY, CASTLE, WAIVED], "start": "2026-12-22", "end": "2026-12-22"}
    return priced


def test_each_player_with_a_game_that_night_has_a_price():
    priced = _priced(_answer())
    assert (priced.available, priced.state) == (True, 1766400000123)
    assert [(p.player_id, p.team, p.chance, p.minutes) for p in priced.prices] == [
        (WEMBY, "SAS", 0.9, 32.4), (CASTLE, "SAS", 0.6, 32.4)]
    assert priced.prices[0].line == LINE


def test_a_game_on_another_night_is_no_price_of_this_one():
    answer = _answer()
    answer["players"][0]["nights"].insert(0, {**_night(0.2), "date": "2026-12-21"})
    assert [p.chance for p in _priced(answer).prices] == [0.9, 0.6]


def _change(path: tuple, value):
    def change(answer):
        for key in path[:-1]:
            answer = answer[key]
        answer[path[-1]] = value
    return change


@pytest.mark.parametrize("change, reason", [
    (_change(("players", 0, "player_id"), CASTLE), "features_partial_answer"),
    (lambda answer: answer["players"].pop(), "features_partial_answer"),
    (_change(("players", 0, "nights", 0, "chance"), None), "features_malformed_response"),
    # what the contract leaves open, and this question does not
    (_change(("players", 0, "nights", 0, "line"), None), "features_malformed_response"),
])
def test_an_answer_that_is_not_the_whole_night_is_no_price(change, reason):
    answer = copy.deepcopy(_answer())
    change(answer)
    priced = _priced(answer)
    assert (priced.available, priced.reason, priced.prices) == (False, reason, ())


def test_a_game_with_no_team_loses_its_own_price_and_nobody_elses():
    """The engine keeps few states, so the prices of the others could not be asked for again."""
    answer = _answer()
    _change(("players", 0, "team"), None)(answer)
    with capture_logs() as logs:
        priced = _priced(answer)
    assert (priced.available, [p.player_id for p in priced.prices], priced.teamless) == (True, [CASTLE], (WEMBY,))
    assert [(log["event"], log["priced"], log["teamless"]) for log in logs] == [("engine_night_priced", 1, [WEMBY])]


def test_a_refusal_and_a_client_that_is_not_set_up_say_why():
    assert _priced({"error": "the engine has no state"}, status=503).reason == "features_http_503"
    assert EngineClient(None, None).night(NIGHT, (WEMBY,)).reason == "features_not_configured"
