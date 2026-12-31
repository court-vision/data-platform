"""
Data Quality API Routes

Runs the SQL-based data quality checks. What they found is moxie's to say.
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query, Security

from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from schemas.common import ApiStatus
from schemas.quality import (
    DataQualityRunResponse,
    DataQualityRunDetail,
    DataQualityCheckResult,
)
from services.checks.data_quality_service import DataQualityService


router = APIRouter(prefix="/quality", tags=["quality"])
_service = DataQualityService()


def _to_run_detail(payload: dict) -> DataQualityRunDetail:
    checks = [DataQualityCheckResult(**c) for c in payload.get("checks", [])]
    base = {k: v for k, v in payload.items() if k != "checks"}
    return DataQualityRunDetail(**base, checks=checks)


@router.post("/run", response_model=DataQualityRunResponse)
async def run_quality_checks(
    _: str = Security(verify_pipeline_token),
    checks: str | None = Query(
        default=None,
        description="Optional comma-separated check names",
    ),
    triggered_by: str = Query(
        default="manual",
        description="Who triggered this run (manual|schedule|ci)",
    ),
) -> DataQualityRunResponse:
    check_names = None
    if checks:
        check_names = [c.strip() for c in checks.split(",") if c.strip()]

    try:
        run, results = await run_in_db_thread(_service.run_checks, check_names, triggered_by)
    except LookupError as none:
        raise HTTPException(status_code=422, detail=str(none)) from None
    return DataQualityRunResponse(
        status=ApiStatus.SUCCESS,
        message="Data quality run completed",
        data=_to_run_detail(run.as_dict(results)),
    )
