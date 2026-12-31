"""
The Ideas page's list: what the engine's build carries (`EngineClient.experiments`), in the
page's shape (services/facts/model_ideas.py). The engine says how the model did with an idea's values
in it; for a part that is live those take it away, so the page turns the comparison round.
"""

import json
from datetime import date

import pytest
import responses
from typestry import features

from services.facts import model_ideas
from services.clients.engine_client import EngineClient

pytestmark = pytest.mark.unit

FEATURES = "http://features.railway.internal:8080"
LIVE, BEFORE = "live-2026-12-23", "live-2026-12-20"


def _held(gain: float, reads: str, better: int = 7, worse: int = 1) -> dict:
    return {"base": 12.4, "idea": round(12.4 * (1 - gain), 4), "gain": gain, "noise": 0.0003, "better": better,
            "worse": worse, "seasons": 8, "reads": reads}


def _run(idea: str, verdict: str, model: str = LIVE, **mark) -> dict:
    held = _held(**(mark or {"gain": 0.002, "reads": "better"}))
    return {
        "idea": idea, "on": "2026-12-23", "model": model, "seasons": ["2025-26", "2026-27"], "nights": 200,
        "lines": 30000, "variants": 9, "values": {"minutes.near_memory": 2.5}, "agreed": 2, "verdict": verdict,
        "board": [{"when": "tonight", "figure": "points", **held}, {"when": "tipoff", "figure": "minutes", **held}],
        "groups": [{"by": "average_minutes", "key": "10_to_20", **held}],
    }


def _idea(name: str, kind: str = "new", runs: tuple = (), **over) -> dict:
    return {"id": name, "name": name.title(), "why": "Because.", "kind": kind, "since": None, "aim": "points",
            "short": None, "step": None, "part": None,
            "needs": None, "variants": 9, "runs": list(runs), **over}


def _answer() -> dict:
    return {
        "model": LIVE,
        "ideas": [
            _idea("recent", runs=(_run("recent", "better"), _run("recent", "same", BEFORE))),
            _idea("opponent", needs="Who a game is against.", variants=0),
            _idea("ramp", "live", since="2026-12-23", runs=(_run("ramp", "worse", gain=-0.004, reads="worse", better=0, worse=7),)),
        ],
        "earlier": [
            {"group": "level", "name": "helps", "gain": 0.0024, "low": 0.0018, "high": 0.003},
            {"group": "rest", "name": "luck", "gain": 0.0009, "low": -0.0001, "high": 0.0019},
            {"group": "rest", "name": "too small", "gain": 0.0002, "low": 0.0001, "high": 0.0003},
        ],
    }


def _ask(answer, status: int = 200):
    with responses.RequestsMock() as rsps:
        rsps.post(f"{FEATURES}{features.EXPERIMENTS.path}", json=answer, status=status)
        found = model_ideas.ask(EngineClient(FEATURES, "token"))
        assert json.loads(rsps.calls[0].request.body) == {}
    return found


def test_an_idea_comes_with_its_runs_newest_first():
    found, why = _ask(_answer())
    assert why is None and found.model == LIVE
    recent, opponent, _ = found.ideas
    assert [run.current for run in recent.runs] == [True, False]
    run = recent.runs[0]
    assert (run.on, run.verdict, run.values, run.agreed) == (date(2026, 12, 23), "better", {"minutes.near_memory": 2.5}, 2)
    mark = run.board[0]
    assert (mark.when, mark.figure, mark.reads, mark.gain, mark.better) == ("tonight", "points", "better", 0.002, 7)
    assert mark.without == 12.4 > mark.with_it
    assert (run.groups[0].by, run.groups[0].key) == ("average_minutes", "10_to_20")
    assert opponent.needs == "Who a game is against." and opponent.runs == []


def test_a_live_part_reads_as_what_having_it_is_worth():
    """The engine ran the model without it, and was worse in seven seasons and the same in one: it earns
    its place in seven."""
    ramp = _ask(_answer())[0].ideas[2]
    run = ramp.runs[0]
    assert (ramp.kind, ramp.since, run.verdict) == ("live", date(2026, 12, 23), "better")
    for held in (*run.board, *run.groups):
        assert (held.gain, held.reads, held.better, held.seasons) == (0.004, "better", 7, 8)
        assert held.with_it == 12.4 < held.without


def test_an_earlier_idea_helps_when_it_is_no_luck_and_enough_to_matter():
    assert [idea.helps for idea in _ask(_answer())[0].earlier] == [True, False, False]


@pytest.mark.parametrize("answer, status, reason", [
    ({"error": "no"}, 500, "features_http_500"),
    ({**_answer(), "ideas": None}, 200, "features_malformed_response"),
])
def test_an_engine_that_cannot_say_is_a_reason_and_no_list(answer, status, reason):
    assert _ask(answer, status) == (None, reason)


def test_an_engine_that_is_not_set_up_says_so():
    assert model_ideas.ask(EngineClient(None, None)) == (None, "features_not_configured")
