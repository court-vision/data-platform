"""
The team a player was on, on a date of the refit's samples (services/facts/status_refit.py). The samples
themselves run in tests/integration/test_status_refit_samples.py, and the fit is the engine's.
"""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from services.facts.status_refit import team_on

pytestmark = pytest.mark.unit

DAY = date(2026, 12, 1)


def test_a_traded_players_team_on_a_date_comes_from_his_own_lines():
    lines = [(DAY - timedelta(days=10), "DAL"), (DAY - timedelta(days=2), "DAL"), (DAY, "DAL"),
             (DAY + timedelta(days=5), "LAL")]

    assert team_on(lines, DAY, "LAL") == "DAL"                          # his line that day
    assert team_on(lines, DAY - timedelta(days=1), "LAL") == "DAL"      # his last before it
    assert team_on(lines, DAY + timedelta(days=7), "LAL") == "LAL"
    assert team_on(lines[3:], DAY, "BOS") == "LAL"                      # only a line after it
    assert team_on([], DAY, "BOS") == "BOS"                             # no lines: his profile's
