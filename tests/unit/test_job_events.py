"""
JobEvents.dates: the dates a cron-runner event body names, for the routes that take dated events.
"""

from datetime import date

import pytest

from schemas.job_events import JobEvents


def _body(*keys: dict, kind: str = "post_game.due") -> JobEvents:
    return JobEvents.model_validate(
        {"trigger": "event", "events": [{"id": i, "kind": kind, "keys": k} for i, k in enumerate(keys, 1)]}
    )


@pytest.mark.unit
class TestDates:
    def test_dates_are_read_sorted_and_once(self):
        body = _body({"dates": ["2026-03-05", "2026-03-04"]}, {"dates": ["2026-03-04"]})
        assert body.dates(["post_game.due"]) == [date(2026, 3, 4), date(2026, 3, 5)]

    def test_only_the_kinds_asked_for(self):
        assert _body({"dates": ["2026-03-04"]}, kind="slate.final").dates(["post_game.due"]) == []

    @pytest.mark.parametrize("dates", [42, "2026-03-04", {"day": "2026-03-04"}, None])
    def test_a_dates_value_that_is_not_a_list_is_left_out(self, dates):
        body = _body({"dates": dates}, {"dates": ["2026-03-04"]})
        assert body.dates(["post_game.due"]) == [date(2026, 3, 4)]

    def test_an_unreadable_date_is_left_out(self):
        assert _body({"dates": ["not a date", 7, "2026-03-04"]}).dates(["post_game.due"]) == [date(2026, 3, 4)]
