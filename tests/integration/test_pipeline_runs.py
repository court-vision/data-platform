"""services/pipeline_runs.py against Postgres: a pipeline's runs, and how it stands, from what the metrics proxy keeps."""

from __future__ import annotations

from datetime import datetime, time, timedelta

import metrics_client
import pytest

from api.v1 import dashboard
from core.locks import pipeline_lock
from db.base import db
from cv_core.db.models.pipeline_run import PipelineRun
from services import pipeline_runs
from services.cut_runs import close_cut_runs
from tests.metric_tables import ran

pytestmark = pytest.mark.integration

NOW = datetime(2026, 3, 5, 13, 0)
MINUTE, DAY = timedelta(minutes=1), timedelta(days=1)


@pytest.fixture(autouse=True)
def _tables(metric_tables):
    yield


def _day(pipeline: str, back: int, *, ok: int = 0, refused: int = 0, failed: int = 0, cut: int = 0) -> None:
    ended = ok + refused + failed
    db.execute_sql("INSERT INTO ops.metric_days VALUES (%s, 'data-platform', 'pipeline.run', %s, %s, %s, %s, %s, %s, 0, NULL, '{}')",
                   (NOW.date() - back * DAY, pipeline, ended + cut, ok, refused + cut, failed, ended))


def test_a_pipelines_runs_the_newest_first():
    ran("team_stats", NOW, run="r1", records=30, seconds=12)
    ran("team_stats", NOW + MINUTE, "refused", why="its source isn't in yet", run="r2", seconds=1)
    ran("team_stats", NOW + 2 * MINUTE, "failed", why="ReadTimeout", run="r3", seconds=60)
    ran("game_plays", NOW + 3 * MINUTE, run="r4", records=5)

    runs = pipeline_runs.newest("team_stats", 50)
    assert [(run.id, run.status, run.why, run.records_processed) for run in runs] == [
        ("r3", "failed", "ReadTimeout", None), ("r2", "not_ready", "its source isn't in yet", None), ("r1", "success", None, 30)]
    # The point is made as the run ends
    assert (runs[0].started_at, runs[0].completed_at, runs[0].duration_seconds) == (NOW + MINUTE, NOW + 2 * MINUTE, 60)
    assert [run.id for run in pipeline_runs.newest("team_stats", 1)] == ["r3"]


def test_a_run_that_was_cut_off_failed_when_it_began(proxy):
    run = PipelineRun.create(pipeline_name="team_stats", status="running", started_at=NOW)
    ran("team_stats", NOW + 5 * MINUTE, run="again", records=30)           # before anybody found the other
    assert close_cut_runs() == 1
    metrics_client.flush(1)

    first, cut = pipeline_runs.newest("team_stats", 50)
    assert first.id == "again"
    assert (cut.id, cut.status, cut.why, cut.started_at, cut.duration_seconds) == (str(run.id), "failed", "it was cut off", NOW, None)
    # It is no failure of the pipeline's own
    assert pipeline_runs.latest(["team_stats"])["team_stats"].error_streak == 0


def test_a_run_that_sent_no_id_goes_by_its_points():
    point = ran("team_stats", NOW)
    (run,) = pipeline_runs.newest("team_stats", 50)
    assert (run.id, run.records_processed) == (point, None)


def test_how_a_pipeline_stands():
    ran("team_stats", NOW, run="r1", records=30)
    for minutes, outcome in enumerate(["failed", "refused", "failed"], start=1):
        ran("team_stats", NOW + minutes * MINUTE, outcome, run=f"after-{minutes}")
    ran("game_plays", NOW, "failed", run="before")
    ran("game_plays", NOW + MINUTE, run="r2", records=5)

    latest = pipeline_runs.latest(["team_stats", "game_plays", "player_ownership"])
    assert {name: (one.newest.id, one.last_success_at, one.error_streak) for name, one in latest.items()} == {
        "team_stats": ("after-3", NOW, 2),              # the one that found its source not ready is no failure
        "game_plays": ("r2", NOW + MINUTE, 0),
    }


def test_runs_of_long_ago_are_known_by_their_day():
    def noon(back: int) -> datetime:
        return datetime.combine(NOW.date() - back * DAY, time(12))

    ran("playoffs", NOW, "failed", run="r1")
    _day("playoffs", 40, failed=2)
    _day("playoffs", 90, ok=1, failed=1)
    _day("season_history", 100, ok=2)
    _day("season_history", 60, failed=1, refused=3)
    _day("game_schedule", 40, refused=1)
    _day("player_profiles", 40, cut=1)

    latest = pipeline_runs.latest(["playoffs", "season_history", "game_schedule", "player_profiles"])
    assert {name: (one.newest.status, one.newest.started_at, one.last_success_at) for name, one in latest.items()} == {
        "playoffs": ("failed", NOW - timedelta(seconds=9), noon(90)),
        "season_history": ("failed", noon(60), noon(100)),
        "game_schedule": ("not_ready", noon(40), None),
        "player_profiles": ("failed", noon(40), None),          # it was cut off
    }
    # Since the last day that it worked, the runs of the last 30 days among them
    assert {name: one.error_streak for name, one in latest.items()} == {
        "playoffs": 3, "season_history": 1, "game_schedule": 0, "player_profiles": 0}


def test_the_page_of_a_pipeline_that_is_running():
    """Its lock says so: the run under way has no point yet."""
    success = NOW - DAY
    ran("team_stats", success, records=30)
    for minutes in range(3):
        ran("team_stats", NOW + minutes * MINUTE, "failed", why="ReadTimeout")

    with pipeline_lock("team_stats"):
        page = dashboard._build_runs("team_stats", 2)
        overview = {row.name: row for row in dashboard._build_pipeline_health()}
    assert page.pipeline.is_running is True
    assert [run.status for run in page.runs] == ["failed", "failed"]
    # All time, not the two runs shown
    assert (page.summary.succeeded, page.summary.last_success_at) == (0, success)
    assert {name for name, row in overview.items() if row.is_running} == {"team_stats"}
    assert (overview["team_stats"].last_status, overview["team_stats"].error_streak) == ("failed", 3)
    assert (overview["game_plays"].last_status, overview["game_plays"].last_run_at) == (None, None)
    assert dashboard._build_runs("team_stats", 2).pipeline.is_running is False
