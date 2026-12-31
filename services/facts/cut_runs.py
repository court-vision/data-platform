"""
Runs that were cut off: rows of nba.pipeline_runs still marked `running` with nobody running them.

A deploy leaves two containers up at once, the old one finishing what it was asked before Railway stops it. So
a `running` row says nothing about whether its run is alive. The pipeline's execution lock does (core/locks.py):
a run takes it before it writes its row and lets go of it after the row's end, and Postgres frees it when the
process dies. A row whose lock is free was cut off, and is closed as failed, so that whoever waits for that
pipeline runs it again. One whose lock is held is left to the container that is still on it.

Closed as the service starts, and by each look at a night or a morning: the old container may be stopped with
a run still going, after the new one has started.
"""

from __future__ import annotations

from datetime import datetime

from core.locks import held
from cv_core.db.models.pipeline_run import PipelineRun
from cv_core.logging import get_logger
from services.checks import ops_checks

log = get_logger("cut_runs")

CUT_OFF = "Interrupted by service restart"


def close_cut_runs() -> int:
    """Mark every run that was cut off as failed, and answer how many there were. Blocking DB."""
    running = list(
        PipelineRun.select(PipelineRun.id, PipelineRun.pipeline_name)
        .where(PipelineRun.status == "running")
        .order_by(PipelineRun.started_at.desc())
    )
    if not running:
        return 0
    alive = held({run.pipeline_name for run in running})
    cut = []
    for run in running:
        if run.pipeline_name in alive:
            alive.discard(run.pipeline_name)        # the newest holds the lock: an older one of its name is dead
        else:
            cut.append(run)
    if not cut:
        return 0
    # Only rows still running: one of them may have ended since it was read, and then its lock was free too
    closed = list(
        PipelineRun.update(status="failed", completed_at=datetime.utcnow(), error_message=CUT_OFF)
        .where(PipelineRun.id.in_([run.id for run in cut]) & (PipelineRun.status == "running"))
        .returning(PipelineRun.id, PipelineRun.pipeline_name, PipelineRun.started_at)
        .execute()
    )
    for run in closed:
        ops_checks.pipeline_cut_off(run.pipeline_name, run.id, run.started_at)
    if closed:
        log.warning("cut_runs_closed", count=len(closed), pipelines=sorted({run.pipeline_name for run in closed}))
    return len(closed)
