"""
What services/pages/model_lines.py says of the model's steps, and of what went live in
it between two nights. The reads are held in tests/integration/test_model_score_pipeline.py.
"""

from dataclasses import replace
from datetime import date, timedelta
from typing import get_args

import pytest
from typestry import features

from services.clients.engine_client import FIGURES
from services.pages.model_lines import STEPS, changes, steps_of
from services.facts.model_scores import Night
from tests.unit.test_model_scores import _night

pytestmark = pytest.mark.unit

BASE = "live-2026-27-2026-11-15"
DAY = date(2026, 12, 20)


def _idea(id: str, step: str, part: str, since: str) -> dict:
    return {"id": id, "name": f"All of {id}", "short": id, "step": step, "part": part, "since": since}


IDEAS = [
    _idea("own record", "teammates", "live", "2026-11-15"),
    _idea("teammates tonight", "teammates", "near", "2026-12-20"),
    _idea("preseason fades", "recent", "prior", "2026-12-20"),
    _idea("back-to-backs", "chance", "chances", "2026-12-23"),
]


def _on(day: date, version: str) -> Night:
    return replace(_night(0), game_date=day, version=BASE + version)


def test_every_step_the_engine_has_is_named():
    assert set(STEPS) == set(get_args(features.LineStep.__value__)) - {"chance"}
    assert FIGURES[:3] == ("points", "min", "pts") and len(FIGURES) == 14


def test_a_step_carries_its_ideas_the_newest_first():
    usual, teammates = steps_of(["usual", "teammates"], IDEAS)
    assert (usual.name, usual.ideas) == ("His usual line", [])
    assert [idea.short for idea in teammates.ideas] == ["teammates tonight", "own record"]
    assert steps_of(["brand_new"], [])[0].name == "brand_new"


@pytest.mark.parametrize("before, after, said", [
    ("", "", []),
    ("+status-4", "+status-5", []),                                         # the daily table
    ("", "+near-2026-12-20+prior-2026-12-20", ["teammates tonight", "preseason fades"]),
    ("", "+chances-2026-12-23", []),                                        # no line has it
    ("+near-2026-11-01", "+near-2026-12-21", ["teammates tonight"]),
    ("", "+fit-3", ["Refit 3"]),
    ("", "+brand_new-2026-12-20", ["brand_new"]),
    ("+near-2026-12-20", "", []),
])
def test_what_went_live_between_two_nights(before, after, said):
    assert changes(_on(DAY, before), _on(DAY + timedelta(days=1), after), IDEAS) == said


def test_a_part_older_than_the_night_before_was_fitted_again():
    first, second = _on(date(2026, 12, 28), "+near-2026-12-20"), _on(date(2026, 12, 29), "+near-2026-12-28")
    assert changes(first, second, IDEAS) == ["teammates tonight, fitted again"]
    assert changes(None, second, IDEAS) == []
    # the engine did not tell its ideas
    assert changes(first, second, []) == ["near"]
