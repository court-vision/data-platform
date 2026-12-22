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

from services.engine_client import LINES_PATH, EngineClient, PricedNight
from services.live_projection_shapes import LINE_KEYS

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
        "state": {"version": 1766400000123, "as_of": "2026-12-22", "basis": "now"},
        "players": [
            {"player_id": WEMBY, "team": "SAS", "nights": [_night(0.9)]},
            {"player_id": CASTLE, "team": "SAS", "nights": [_night(0.6)]},
            {"player_id": WAIVED, "absent": "no projection", "team": None, "nights": []},
        ],
    }


def _priced(answer, status: int = 200) -> PricedNight:
    with responses.RequestsMock() as rsps:
        rsps.post(f"{FEATURES}{LINES_PATH}", json=answer, status=status)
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
    (_change(("players", 0, "nights", 0, "line"), {"pts": 20.0}), "features_malformed_response"),
    (_change(("state",), {}), "features_malformed_response"),
    (_change(("players",), None), "features_malformed_response"),
])
def test_an_answer_that_is_not_the_whole_night_is_no_price(change, reason):
    answer = copy.deepcopy(_answer())
    change(answer)
    priced = _priced(answer)
    assert (priced.available, priced.reason, priced.prices) == (False, reason, ())


def test_a_refusal_and_a_client_that_is_not_set_up_say_why():
    assert _priced({"error": "the engine has no state"}, status=503).reason == "features_http_503"
    assert EngineClient(None, None).night(NIGHT, (WEMBY,)).reason == "features_not_configured"
