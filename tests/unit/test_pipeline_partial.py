"""
Partial success: `increment_failed` makes a successful run `partial` and the
result carries the counters. Each run is measured as it ends: `pipeline.run`
says whether it went through, `pipeline.whole` whether it got nearly all of
what it went for (services/checks/ops_checks.py). A raising pipeline goes through
`BasePipeline._run_sync` to `mark_failed` -> Sentry and a failed point, unless
what it raised is `DataNotReady`: a failed run still, but a normal no and
nothing to Sentry.
"""

import threading
import uuid
from contextlib import nullcontext

import pytest
from structlog.testing import capture_logs

from pipelines import base as base_module
from pipelines import context as context_module
from pipelines.base import BasePipeline, DataNotReady
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext


def _outcomes(points) -> list[tuple]:
    return [(point["subject"], point["outcome"], point.get("why")) for point in points]


@pytest.mark.unit
def test_increment_failed_marks_the_run_partial(measured):
    ctx = PipelineContext("demo")
    ctx.increment_records(8)
    ctx.increment_failed(2, "team_processing_error")
    ctx.increment_skipped(1, "no_matchup_data")

    result = ctx.mark_success()

    assert result.status == "success"
    assert result.partial is True
    assert (result.records_processed, result.records_failed, result.records_skipped) == (8, 2, 1)
    assert result.message == "demo completed successfully — 2 of 10 records failed (team_processing_error=2)"
    (whole,) = measured("pipeline.whole")
    assert (whole["outcome"], whole["value"]) == ("ok", 2)      # exactly 20 % is not "more than 20 %"


@pytest.mark.unit
def test_clean_run_is_not_partial(measured):
    ctx = PipelineContext("demo")
    ctx.increment_records(3)
    result = ctx.mark_success()
    assert result.partial is False
    assert result.records_failed == 0 and result.records_skipped == 0
    assert result.message == "demo completed successfully"
    assert _outcomes(measured("pipeline.run") + measured("pipeline.whole")) == [("demo", "ok", None)] * 2


@pytest.mark.unit
@pytest.mark.parametrize("got, lost, reason, why", [
    (0, 3, "RuntimeError", "3 of 3 lost: RuntimeError 3"),              # nothing succeeded
    (7, 3, "upsert_failed", "3 of 10 lost: upsert_failed 3"),           # more than a fifth
])
def test_a_run_that_lost_a_lot_is_not_whole(measured, got, lost, reason, why):
    ctx = PipelineContext("demo")
    ctx.increment_records(got)
    ctx.increment_failed(lost, reason)

    assert ctx.mark_success().partial is True

    assert _outcomes(measured("pipeline.run")) == [("demo", "ok", None)]
    (whole,) = measured("pipeline.whole")
    assert (whole["outcome"], whole["why"], whole["value"]) == ("failed", why, lost)
    assert whole["detail"] == {"run": str(ctx.run_id)}


# ---- full lifecycle through BasePipeline._run_sync (DB stubbed) ---------------


class StubDB:
    def __init__(self):
        self._closed = True
        self.events = []

    def is_closed(self):
        return self._closed

    def connect(self):
        self._closed = False
        self.events.append("connect")

    def close(self):
        self._closed = True
        self.events.append("close")


class FakePipelineRun:
    instances = []

    def __init__(self, name):
        self.id = uuid.uuid4()
        self.pipeline_name = name
        self.status = "running"
        self.records_processed = 0
        self.error_message = None

    @classmethod
    def start_run(cls, pipeline_name):
        run = cls(pipeline_name)
        cls.instances.append(run)
        return run

    def mark_success(self, records_processed=0):
        self.status, self.records_processed = "success", records_processed

    def mark_failed(self, error_message):
        self.status, self.error_message = "failed", error_message


def _config(name="demo"):
    return PipelineConfig(name=name, display_name="Demo Pipeline", description="test",
                          target_table="nba.demo", category=PipelineCategory.POST_GAME)


@pytest.fixture
def lifecycle(monkeypatch):
    FakePipelineRun.instances = []
    stub_db = StubDB()
    monkeypatch.setattr(base_module, "db", stub_db)
    monkeypatch.setattr(base_module, "pipeline_lock", lambda _name: nullcontext())
    monkeypatch.setattr(context_module, "PipelineRun", FakePipelineRun)
    return stub_db


@pytest.mark.unit
def test_mark_failed_reports_sentry_and_a_failed_point(measured, lifecycle, monkeypatch):
    captured = []
    monkeypatch.setattr(context_module.sentry_sdk, "is_initialized", lambda: True)
    monkeypatch.setattr(context_module.sentry_sdk, "capture_exception", lambda exc: captured.append(exc))

    class Boom(BasePipeline):
        config = _config()

        def execute(self, ctx):
            ctx.increment_records(4)
            raise ValueError("bad row")

    result = Boom()._run_sync()

    assert result.status == "error"
    assert result.message == "demo failed: ValueError"  # stands beside the pipeline in Restate
    assert "ValueError: bad row" in result.error
    assert [type(e).__name__ for e in captured] == ["ValueError"]
    assert FakePipelineRun.instances[0].status == "failed"
    assert lifecycle.events == ["connect", "close"]

    (run,) = measured("pipeline.run")
    # What the error said is in Sentry and the logs: a point holds its kind
    assert (run["subject"], run["outcome"], run["why"]) == ("demo", "failed", "ValueError")
    assert run["detail"] == {"run": str(FakePipelineRun.instances[0].id)} and run["value"] >= 0
    assert measured("pipeline.whole") == []


@pytest.mark.unit
def test_a_pipeline_waiting_on_its_data_is_a_failed_run_but_not_a_crash(measured, lifecycle, monkeypatch):
    captured = []
    monkeypatch.setattr(context_module.sentry_sdk, "is_initialized", lambda: True)
    monkeypatch.setattr(context_module.sentry_sdk, "capture_exception", lambda exc: captured.append(exc))

    class Waiting(BasePipeline):
        config = _config()

        def execute(self, ctx):
            raise DataNotReady("2 team(s) that played are missing a game. Data not ready yet — will retry.")

    with capture_logs() as logs:
        result = Waiting()._run_sync()

    # To the batch and to gofer it is the failure it always was: the
    # run is recorded failed, so it has no success and the next poll retries.
    assert result.status == "error"
    assert "Data not ready yet — will retry" in result.error
    assert FakePipelineRun.instances[0].status == "failed"
    assert "Data not ready yet" in FakePipelineRun.instances[0].error_message

    # One poll in a dozen like it a night: nothing to Sentry, a warning in the log.
    assert captured == []
    by_event = {entry["event"]: entry for entry in logs}
    assert by_event["pipeline_not_ready"]["log_level"] == "warning"
    assert "pipeline_failed" not in by_event

    assert _outcomes(measured("pipeline.run")) == [("demo", "refused", "its source isn't in yet")]


@pytest.mark.unit
def test_a_night_of_waiting_does_not_mask_a_real_failure(measured, lifecycle, monkeypatch):
    captured = []
    monkeypatch.setattr(context_module.sentry_sdk, "is_initialized", lambda: True)
    monkeypatch.setattr(context_module.sentry_sdk, "capture_exception", lambda exc: captured.append(exc))
    polls = iter([DataNotReady("not yet"), DataNotReady("not yet"), DataNotReady("not yet"), KeyError("GP")])

    class Season(BasePipeline):
        config = _config()

        def execute(self, ctx):
            raise next(polls)

    for _ in range(4):
        assert Season()._run_sync().status == "error"

    assert [outcome for _, outcome, _ in _outcomes(measured("pipeline.run"))] == ["refused"] * 3 + ["failed"]
    assert [type(exc).__name__ for exc in captured] == ["KeyError"]
    assert [run.status for run in FakePipelineRun.instances] == ["failed"] * 4


@pytest.mark.unit
def test_successful_lifecycle_returns_partial_counters(measured, lifecycle):
    class Mostly(BasePipeline):
        config = _config()

        def execute(self, ctx):
            ctx.increment_records(9)
            ctx.increment_failed(1, "upsert_failed")

    result = Mostly()._run_sync()

    assert result.status == "success" and result.partial is True
    assert result.records_failed == 1
    assert FakePipelineRun.instances[0].records_processed == 9
    (run,) = measured("pipeline.run")
    assert run["detail"] == {"run": str(FakePipelineRun.instances[0].id), "records": 9}
    # 10 % failed: partial, and nothing to look at
    assert _outcomes(measured("pipeline.run") + measured("pipeline.whole")) == [("demo", "ok", None)] * 2


@pytest.mark.unit
def test_measuring_works_on_the_pipeline_thread(measured, lifecycle):
    """Recording is sync and runs inside _run_sync's worker thread: no event loop needed."""
    seen = {}

    class Boom(BasePipeline):
        config = _config()

        def execute(self, ctx):
            seen["thread"] = threading.get_ident()
            raise RuntimeError("x")

    worker = threading.Thread(target=lambda: Boom()._run_sync())
    worker.start()
    worker.join()

    assert seen["thread"] != threading.get_ident()
    assert _outcomes(measured("pipeline.run")) == [("demo", "failed", "RuntimeError")]
