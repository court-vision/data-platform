"""
`EngineClient.scored`: how a morning's stored rows did on a night since. What
it answers is stored as the night's score, so it is the night asked about,
about every player sent, or nothing.
"""

import copy
import json
from datetime import date
from typing import Optional

import pytest
import responses
from typestry import features

from services.clients.engine_client import FIGURES, EngineClient, ScoredNight

pytestmark = pytest.mark.unit

FEATURES = "http://features.railway.internal:8080"
MORNING, NIGHT = date(2026, 12, 13), date(2026, 12, 20)
WEMBY, CASTLE = 1641705, 1642264
WEIGHTS = {"pts": 1.0, "reb": 1.0}
PLAYERS = [{"player_id": pid, "line": {}, "raw": {}, "age": 22.9, "average": None, "had": None}
           for pid in (WEMBY, CASTLE)]


LINE = [float(k) for k in range(len(FIGURES))]


def _miss(n: int) -> dict:
    return {"n": n, "said": 40.1 * n, "had": 51.0 * n, "off": 10.9 * n, "squared": 118.81 * n}


def _answer() -> dict:
    odds = {"n": 2, "said": 1.5, "played": 1, "squared": 0.41}
    return {
        "as_of": MORNING.isoformat(), "game_date": NIGHT.isoformat(), "versions": ["v1"], "players": 2, "played": 1,
        "score": {
            "points": _miss(1), "minutes": _miss(1), "points_at_his_minutes": _miss(1), "stats": {"pts": _miss(1)},
            "against_average": {"points": {"said": _miss(1), "average": _miss(1)}},
            "chance": odds, "chance_bins": [{"from": 0.0, **odds}],
            "groups": [{"by": "age", "key": "22_under", "points": _miss(1), "minutes": _miss(1), "chance": odds}],
        },
        "figures": list(FIGURES), "steps": None, "no_steps": None,
        "nights": [
            {"player_id": WEMBY, "chance": 0.9, "minutes": 32.4, "points": 40.1, "had_minutes": 35.0, "had_points": 51.0,
             "line": LINE, "had": LINE, "steps": None},
            {"player_id": CASTLE, "chance": 0.6, "minutes": 28.0, "points": 27.0, "had_minutes": None, "had_points": None,
             "line": LINE, "had": None, "steps": None},
        ],
    }


def _scored(answer, status: int = 200, steps_of: Optional[str] = None) -> ScoredNight:
    with responses.RequestsMock() as rsps:
        rsps.post(f"{FEATURES}{features.MORNING_SCORE.path}", json=answer, status=status)
        scored = EngineClient(FEATURES, "token").scored(MORNING, NIGHT, WEIGHTS, PLAYERS, steps_of)
        sent = json.loads(rsps.calls[0].request.body)
    assert sent == {"as_of": "2026-12-13", "game_date": "2026-12-20", "weights": WEIGHTS, "players": PLAYERS,
                    **({"steps": {"season": steps_of}} if steps_of else {})}
    return scored


def test_a_night_comes_back_as_it_is_stored():
    scored = _scored(_answer())
    assert (scored.available, scored.versions, scored.players, scored.played) == (True, ("v1",), 2, 1)
    assert scored.score == _answer()["score"]
    assert [p["player_id"] for p in scored.nights] == [WEMBY, CASTLE] and scored.nights[1]["had_points"] is None


def _with_steps() -> dict:
    answer = _answer()
    answer["steps"] = {"steps": ["usual", "opponent"], "said": [LINE, LINE], "squared": [LINE, LINE]}
    answer["nights"][0]["steps"] = [LINE, LINE]
    return answer


def test_the_steps_behind_the_lines_come_when_they_are_asked_for():
    scored = _scored(_with_steps(), steps_of="2026-27")
    assert scored.available and scored.steps == _with_steps()["steps"]
    assert scored.nights[0]["steps"] == [LINE, LINE] and scored.nights[1]["steps"] is None

    # a night the engine can't tell them of is scored all the same
    without = _answer() | {"no_steps": "the morning's reads failed"}
    scored = _scored(without, steps_of="2026-27")
    assert (scored.available, scored.steps, scored.no_steps) == (True, None, "the morning's reads failed")


@pytest.mark.parametrize("change", [
    lambda answer: answer["figures"].reverse(),
    lambda answer: answer["nights"][1].update(line=LINE[:-1]),
    lambda answer: answer["nights"][0].update(had=LINE[:-1]),
    lambda answer: answer["nights"][0].update(steps=[LINE]),
    lambda answer: answer["nights"][0].update(steps=[LINE, LINE[1:]]),
    lambda answer: answer["steps"].update(said=[LINE]),
    lambda answer: answer.update(steps=None),
])
def test_lines_of_other_figures_or_steps_are_no_answer(change):
    # the lists are stored as they come, and say nothing of what they hold
    answer = copy.deepcopy(_with_steps())
    change(answer)
    assert _scored(answer, steps_of="2026-27").reason == "features_malformed_response"


def _change(path: tuple, value):
    def change(answer):
        for key in path[:-1]:
            answer = answer[key]
        answer[path[-1]] = value
    return change


@pytest.mark.parametrize("change, reason", [
    (_change(("as_of",), "2026-12-12"), "features_wrong_night"),
    (_change(("game_date",), "2026-12-21"), "features_wrong_night"),
    (_change(("nights", 1, "player_id"), WEMBY), "features_partial_answer"),
    (_change(("nights",), []), "features_partial_answer"),
    (_change(("played",), 2), "features_partial_answer"),
    (_change(("score", "points", "n"), 2), "features_partial_answer"),
    (_change(("score", "chance", "n"), 1), "features_partial_answer"),
    (_change(("score", "minutes"), None), "features_malformed_response"),
    (_change(("nights", 0, "had_minutes"), None), "features_malformed_response"),
    (_change(("versions",), []), "features_malformed_response"),
])
def test_an_answer_that_is_not_the_whole_night_asked_about_is_none(change, reason):
    answer = copy.deepcopy(_answer())
    change(answer)
    scored = _scored(answer)
    assert (scored.available, scored.reason, scored.score) == (False, reason, None)


def test_a_refusal_and_a_service_not_set_up_say_so():
    assert _scored({"error": "player 1 is sent twice"}, status=400).reason == "features_http_400"
    assert EngineClient(None, None).scored(MORNING, NIGHT, WEIGHTS, PLAYERS).reason == "features_not_configured"
