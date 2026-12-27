"""
Cron Job Run API Routes

Endpoints for gofer execution reports. gofer POSTs a report
after each job completes; the dashboard reads the history for the timeline.

Routes:
    POST /v1/internal/cron/job-runs   — ingest one run report (gofer)
    GET  /v1/internal/cron/job-runs   — list recent runs (dashboard)

Each report is also a point of the metric `job.run`, whose rules say how many failures
in a row of which job the owners hear of (services/ops_checks.py).
"""

from typing import Optional

from fastapi import APIRouter, Query, Security

from cv_core.logging import get_logger
from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from db.models.nba.cron_job_run import CronJobRun
from schemas.cron import CronJobRunCreate, CronJobRunEntry
from services import ops_checks

router = APIRouter(prefix="/cron", tags=["cron"])
log = get_logger("cron_api")


def _row_to_entry(row: CronJobRun) -> CronJobRunEntry:
    return CronJobRunEntry(
        id=str(row.id),
        job_name=row.job_name,
        triggered_at=row.triggered_at,
        completed_at=row.completed_at,
        duration_ms=row.duration_ms,
        duration_seconds=row.duration_seconds,
        result=row.result,
        http_status=row.http_status,
        attempts=row.attempts,
        error_message=row.error_message,
        response_snippet=row.response_snippet,
    )


@router.post("/job-runs", status_code=201)
async def ingest_cron_run(
    body: CronJobRunCreate,
    _: str = Security(verify_pipeline_token),
) -> dict:
    """
    Ingest a cron job execution report from gofer.
    Called fire-and-forget by gofer after each trigger attempt.
    """
    def _write() -> None:
        CronJobRun.create(
            job_name=body.job_name,
            triggered_at=body.triggered_at,
            completed_at=body.completed_at,
            duration_ms=body.duration_ms,
            result=body.result,
            http_status=body.http_status,
            attempts=body.attempts,
            error_message=body.error_message,
            response_snippet=body.response_snippet,
        )

    await run_in_db_thread(_write)
    # Once it is kept: gofer sends a report again when this fails, and one run mustn't count twice
    ops_checks.job_ran(body.job_name, body.result == "success", at=body.triggered_at, ms=body.duration_ms,
                       status=body.http_status)
    log.info("cron_run_ingested", job=body.job_name, result=body.result)

    return {"status": "ok"}


@router.get("/job-runs", response_model=list[CronJobRunEntry])
async def list_cron_runs(
    _: str = Security(verify_pipeline_token),
    limit: int = Query(default=200, ge=1, le=500),
    job_name: Optional[str] = Query(default=None),
) -> list[CronJobRunEntry]:
    """
    Return recent cron job runs for the dashboard timeline.
    Optionally filter to a single job by name.
    """
    def _query() -> list[CronJobRun]:
        if job_name:
            return CronJobRun.recent_for_job(job_name, limit=limit)
        return CronJobRun.recent(limit=limit)

    rows = await run_in_db_thread(_query)
    return [_row_to_entry(r) for r in rows]
