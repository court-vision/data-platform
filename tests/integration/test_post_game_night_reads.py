"""
What a look at a post-game night reads and writes, against Postgres: the newest
run and how it ended, the night's successes between its last tip and the next
night's, whether a night has begun, and the next game night.
"""

from datetime import date, datetime, time, timedelta

import pytest
import pytz

from db.base import db
from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import ALL_SKIPPED, DISPATCHED, PipelineBatch
from cv_core.db.models.pipeline_run import PipelineRun

NIGHT = date(2026, 3, 4)
SINCE = datetime(2026, 3, 5, 3, 0)   # the night's last tip, 22:00 ET, naive UTC


def _run(name: str, started: datetime, status: str) -> None:
    PipelineRun.create(pipeline_name=name, started_at=started, status=status)


@pytest.mark.integration
class TestTheNewestRun:
    def test_a_failed_newest_run_gives_its_start_and_status(self, integration_db):
        _run("player_game_stats", datetime(2026, 3, 5, 5, 45), "success")
        _run("player_game_stats", datetime(2026, 3, 5, 6, 0), "failed")
        assert PipelineRun.last_run_since("player_game_stats", SINCE) == (datetime(2026, 3, 5, 6, 0), "failed")

    def test_a_success_after_a_failure_is_the_newest(self, integration_db):
        _run("player_game_stats", datetime(2026, 3, 5, 5, 45), "failed")
        _run("player_game_stats", datetime(2026, 3, 5, 6, 0), "success")
        assert PipelineRun.last_run_since("player_game_stats", SINCE) == (datetime(2026, 3, 5, 6, 0), "success")

    def test_last_nights_run_is_not_tonights(self, integration_db):
        _run("player_game_stats", datetime(2026, 3, 4, 6, 0), "failed")
        assert PipelineRun.last_run_since("player_game_stats", SINCE) is None

    def test_a_run_still_going_is_its_own_status(self, integration_db):
        _run("player_game_stats", datetime(2026, 3, 5, 6, 0), "running")
        assert PipelineRun.last_run_since("player_game_stats", SINCE) == (datetime(2026, 3, 5, 6, 0), "running")

    def test_a_timestamptz_start_comes_back_naive_utc(self, integration_db):
        # Production's nba.pipeline_runs.started_at is timestamptz (backend 0001),
        # so Postgres answers an aware time. Dec 14 2026: the post-game look
        # crashed localizing one.
        db.execute_sql(
            "ALTER TABLE nba.pipeline_runs ALTER COLUMN started_at TYPE timestamptz "
            "USING started_at AT TIME ZONE 'UTC'"
        )
        try:
            _run("player_game_stats", datetime(2026, 3, 5, 6, 0, tzinfo=pytz.utc), "failed")
            assert PipelineRun.last_run_since("player_game_stats", SINCE) == (datetime(2026, 3, 5, 6, 0), "failed")
        finally:
            db.execute_sql(
                "ALTER TABLE nba.pipeline_runs ALTER COLUMN started_at TYPE timestamp "
                "USING started_at AT TIME ZONE 'UTC'"
            )


@pytest.mark.integration
class TestTheNightsOwnSuccesses:
    NEXT_SINCE = datetime(2026, 3, 7, 0, 30)   # the next game night's last tip, 19:30 ET on the 6th

    def test_a_success_before_the_next_nights_tip_counts(self, integration_db):
        _run("daily_matchup_scores", datetime(2026, 3, 5, 8, 5), "success")
        assert PipelineRun.was_successful_on_date(
            "daily_matchup_scores", NIGHT, after=SINCE, before=self.NEXT_SINCE
        )

    def test_the_next_nights_success_does_not(self, integration_db):
        _run("daily_matchup_scores", datetime(2026, 3, 7, 8, 5), "success")
        assert not PipelineRun.was_successful_on_date(
            "daily_matchup_scores", NIGHT, after=SINCE, before=self.NEXT_SINCE
        )
        assert PipelineRun.was_successful_on_date("daily_matchup_scores", NIGHT, after=SINCE)


@pytest.mark.integration
class TestANightBegun:
    def test_a_look_that_recorded_a_batch_has_begun_the_night(self, integration_db):
        assert PipelineBatch.started("post_game", NIGHT) is False
        PipelineBatch.open("post_game", NIGHT, ALL_SKIPPED, "time_gated", {})
        assert PipelineBatch.started("post_game", NIGHT) is True
        assert PipelineBatch.started("post_game", NIGHT + timedelta(days=1)) is False
        assert PipelineBatch.started("pre_game", NIGHT) is False

    def test_a_forced_batch_does_not(self, integration_db):
        """An operator's run during the games is not live stats calling them final."""
        PipelineBatch.open("post_game", NIGHT, DISPATCHED, "dispatched", {}, "job-1", True)
        assert PipelineBatch.started("post_game", NIGHT) is False


@pytest.mark.integration
def test_the_next_game_night_is_the_next_date_with_a_tip_time(integration_db):
    def game(game_id: str, day: date, tip):
        Game.create(game_id=game_id, game_date=day, home_team="SAS", away_team="DAL",
                    season="2025-26", start_time_et=tip)

    game("0022500801", NIGHT, time(22, 0))
    game("0022500802", date(2026, 3, 5), None)          # no tip time yet: not a night to plan
    game("0022500803", date(2026, 3, 6), time(19, 30))
    assert Game.next_game_date_after(NIGHT) == date(2026, 3, 6)
    assert Game.next_game_date_after(date(2026, 3, 6)) is None
