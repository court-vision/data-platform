"""
services/metrics_service.py's arithmetic: the days of a window, and what a median or a p95 read from a histogram is.
The SQL runs in tests/integration/test_metrics_queries.py.
"""

import math
from datetime import date, datetime, timezone

import pytest

from services.metrics_service import STEPS, percentile, window_days

pytestmark = pytest.mark.unit


def bucket(value: float) -> str:
    """As the proxy does it (moxie's internal/store/days.go)."""
    return "0" if value <= 0 else f"b{math.floor(math.log2(value) * STEPS)}"


def histogram(values) -> dict[str, int]:
    found: dict[str, int] = {}
    for value in values:
        found[bucket(value)] = found.get(bucket(value), 0) + 1
    return found


def test_a_window_has_todays_utc_day_last():
    late = datetime(2026, 12, 25, 23, 30, tzinfo=timezone.utc)
    days = window_days("7d", late)
    assert (len(days), days[0], days[-1]) == (7, date(2026, 12, 19), date(2026, 12, 25))
    assert len(window_days("90d", late)) == 90


@pytest.mark.parametrize("values", [range(1, 1001), [0.003, 0.004, 0.2, 0.21, 0.22], [1200.0] * 9, [100, 10_000], [7]])
@pytest.mark.parametrize("share", [0.5, 0.95])
def test_it_is_within_five_percent_of_what_postgres_says_of_the_points(values, share):
    """percentile_cont: between two values, that far from the one to the other."""
    values, place = sorted(values), share * (len(values) - 1)
    under, over = values[math.floor(place)], values[math.ceil(place)]
    assert percentile(histogram(values), share) == pytest.approx(under + (over - under) * (place - math.floor(place)), rel=0.05)


def test_what_is_not_above_zero_comes_first():
    assert percentile({"b80": 1, "0": 3, "b-16": 1}, 0.5) == 0.0
    assert percentile({"b80": 9, "0": 1, "b90": 0}, 0.5) > 1000
    assert percentile({}, 0.5) is None
