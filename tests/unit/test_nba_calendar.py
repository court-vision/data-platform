"""The game date a pipeline run is for. The rule itself (6 AM Eastern) is cv_core.nba_calendar's, tested there."""

from datetime import date, datetime

import pytest
import pytz

from pipelines.context import PipelineContext

CENTRAL = pytz.timezone("US/Central")


@pytest.mark.unit
class TestContextGameDate:
    """`ctx.game_date()` is the one accessor every pipeline goes through."""

    def test_backfill_date_wins(self):
        ctx = PipelineContext(
            "t", date_override=date(2026, 1, 1), nba_date=date(2026, 3, 4)
        )
        assert ctx.game_date() == date(2026, 1, 1)

    def test_batch_date_beats_the_clock(self):
        """A batch that straddles the cutoff must not split across two dates."""
        ctx = PipelineContext(
            "t",
            nba_date=date(2026, 3, 4),
            started_at=CENTRAL.localize(datetime(2026, 3, 5, 6, 0)),
        )
        assert ctx.game_date() == date(2026, 3, 4)

    def test_falls_back_to_the_eastern_rule(self):
        ctx = PipelineContext(
            "t", started_at=CENTRAL.localize(datetime(2026, 3, 5, 5, 30))
        )
        # 05:30 CST is 06:30 ET — the hour the two rules disagree about.
        assert ctx.game_date() == date(2026, 3, 5)
