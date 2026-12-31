"""
Pipeline Monitoring Dashboard

The JSON behind the React dashboard (dashboard/, served from / by
main_public). Everything here but the redirect takes the dashboard's own
sign-in (core/dashboard_auth.py).

Routes:
    GET  /v1/dashboard           — redirect to /, where the app lives (no auth)
    GET  /v1/dashboard/status    — every pipeline as registered, which are running, background jobs (signed in)
    GET  /v1/dashboard/services  — running version of each deployed service (signed in)
    GET  /v1/dashboard/freshness — what date each pipeline's table runs through (signed in)
    GET  /v1/dashboard/quality   — every check as it is defined (signed in)
    GET  /v1/dashboard/players   — the names of these players (signed in)

How the pipelines, gofer's jobs and the checks went isn't here: the page asks moxie, which keeps it (api/v1/measured.py).
"""

import asyncio
import textwrap
from datetime import datetime, timezone

import httpx  # noqa: TID251 asks the backend whether it is up
from fastapi import APIRouter, Query, Security
from fastapi.responses import RedirectResponse

from api.v1.pipelines import router as pipelines_router
from core.health import service_info
from core.job_manager import get_job_manager
from core.locks import held
from core.dashboard_auth import signed_in
from cv_core.db.models.nba.players import Player
from core.settings import settings
from db.base import run_in_db_thread
from pipelines import PIPELINE_REGISTRY, PipelineCategory, PipelineConfig
from schemas.dashboard import (
    DashboardStatusData,
    DashboardStatusResponse,
    FreshnessResponse,
    PipelineInfo,
    PlayerNamesResponse,
    QualityCheckInfo,
    QualityChecksResponse,
    ServiceInfo,
    ServicesData,
    ServicesResponse,
)
from schemas.pipeline import PipelineJobInfo
from services.checks.data_quality_service import CORE_SQL_CHECKS, SQLQualityCheck
from services.pages.freshness_service import build_freshness

router = APIRouter(prefix="/dashboard", tags=["dashboard"])


# Where main.py mounts api.v1.pipelines.router. A pipeline's own trigger route is
# this plus its config.trigger_slug; the dashboard's Run gets there through api/v1/by_hand.py.
PIPELINE_ROUTE_PREFIX = "/v1/internal/pipelines"


def trigger_endpoint(config: PipelineConfig) -> str:
    """The route on the private server that runs one pipeline ("" when it has none)."""
    if not config.trigger_slug:
        return ""
    return f"{PIPELINE_ROUTE_PREFIX}/{config.trigger_slug}"


def trigger_accepts_date(config: PipelineConfig) -> bool:
    """Whether the pipeline's trigger route takes ?date= — read off the route
    itself, so the dashboard's date box appears exactly where a backfill can go."""
    if not config.trigger_slug:
        return False
    path = f"/pipelines/{config.trigger_slug}"  # the router's own prefix
    for route in pipelines_router.routes:
        if getattr(route, "path", None) != path:
            continue
        if "POST" not in (getattr(route, "methods", None) or ()):
            continue
        return any(param.name == "date" for param in route.dependant.query_params)
    return False


@router.get("", include_in_schema=False)
async def get_dashboard() -> RedirectResponse:
    """An old bookmark of the dashboard lands on the app."""
    return RedirectResponse(url="/", status_code=307)


@router.get("/status", response_model=DashboardStatusResponse)
async def get_dashboard_status(
    _: None = Security(signed_in),
) -> DashboardStatusResponse:
    """
    Every pipeline as the registry has it, whether it runs right now, and the last 10 background
    jobs from the in-memory job manager.
    """
    pipelines = await run_in_db_thread(_pipelines)

    job_manager = get_job_manager()
    raw_jobs = await job_manager.list_jobs(limit=10)
    recent_jobs = [
        PipelineJobInfo(
            job_id=j.job_id,
            status=j.status,
            created_at=j.created_at,
            started_at=j.started_at,
            completed_at=j.completed_at,
            duration_seconds=j.duration_seconds,
            pipelines_total=j.pipelines_total,
            pipelines_completed=j.pipelines_completed,
            pipelines_failed=j.pipelines_failed,
            current_pipeline=j.current_pipeline,
        )
        for j in raw_jobs
    ]

    return DashboardStatusResponse(
        status="success",
        message=f"Dashboard status for {len(pipelines)} pipelines",
        data=DashboardStatusData(pipelines=pipelines, recent_jobs=recent_jobs),
    )


BACKEND_HEALTH_TIMEOUT_S = 3.0


@router.get("/services", response_model=ServicesResponse)
async def get_services(
    _: None = Security(signed_in),
) -> ServicesResponse:
    """
    The running version of each deployed service, for the dashboard's service
    cards: this process from its own settings, the backend from its /health
    over Railway's private network. Replaces the Deployments section, which
    read a nightly `deploy` cron job that no longer exists.
    """
    # Reads no database, and gets no connection (NO_DB_V1_PATHS in
    # core/db_middleware.py), so the cards still answer in a Postgres outage.
    # A query added here has to come off that list first.
    own = service_info()
    services = [
        ServiceInfo(
            key="data_platform",
            name="Data Platform",
            ok=True,
            version=own["version"],
            environment=own["environment"],
            uptime_s=own["uptime_s"],
        ),
        await asyncio.to_thread(_probe_backend),
    ]
    return ServicesResponse(
        status="success",
        message=f"{len(services)} services",
        data=ServicesData(services=services, fetched_at=datetime.now(timezone.utc)),
    )


@router.get("/freshness", response_model=FreshnessResponse)
async def get_freshness(
    _: None = Security(signed_in),
) -> FreshnessResponse:
    """
    What date each pipeline's table runs through and when it was last written,
    judged against the season calendar and the last settled game date. Its own
    route, so its per-table queries never slow the 30 s status poll.
    """
    data = await run_in_db_thread(build_freshness)
    stale = sum(1 for table in data.tables if table.state == "stale")
    return FreshnessResponse(
        status="success",
        message=f"{len(data.tables)} tables, {stale} stale",
        data=data,
    )


def _probe_backend() -> ServiceInfo:
    """GET /health on the backend. A 503 (degraded) still carries the body."""
    base = (settings.backend_internal_url or "").rstrip("/")
    if not base:
        return ServiceInfo(
            key="backend", name="Backend", configured=False,
            error="BACKEND_INTERNAL_URL is not set",
        )
    try:
        response = httpx.get(f"{base}/health", timeout=BACKEND_HEALTH_TIMEOUT_S)
        return _backend_card(response)
    except Exception as exc:
        return ServiceInfo(key="backend", name="Backend", error=type(exc).__name__)


def _backend_card(response: httpx.Response) -> ServiceInfo:
    """The backend's card from its /health answer. Raises on a body that is not
    one (not JSON, a mistyped field): _probe_backend makes that the card's error,
    so a strange answer costs the backend its card, not this endpoint a 500."""
    body = response.json()
    if not isinstance(body, dict):
        return ServiceInfo(
            key="backend", name="Backend",
            error=f"HTTP {response.status_code}: not a /health body",
        )

    failing = [
        name for name, check in (body.get("checks") or {}).items()
        if isinstance(check, dict) and not check.get("ok")
    ]
    ok = body.get("status") == "ok"
    return ServiceInfo(
        key="backend",
        name="Backend",
        ok=ok,
        version=body.get("version"),
        environment=body.get("environment"),
        uptime_s=body.get("uptime_s"),
        error=None if ok else f"degraded: {', '.join(failing) or f'HTTP {response.status_code}'}",
    )


def _pipelines() -> list[PipelineInfo]:
    """Runs synchronously — caller must wrap in run_in_db_thread."""
    running = held(PIPELINE_REGISTRY)
    return [pipeline_info(name, is_running=name in running) for name in PIPELINE_REGISTRY]


def pipeline_info(name: str, *, is_running: bool = False) -> PipelineInfo:
    """
    The registry entry as the page shows it: only what something acts on.
    config.timeout_seconds is left out because nothing enforces it, and the
    pre-game window is the one the gate uses, default included.
    """
    config = PIPELINE_REGISTRY[name].config
    pre_game = config.category == PipelineCategory.PRE_GAME
    return PipelineInfo(
        name=name,
        display_name=config.display_name,
        description=config.description,
        category=config.category.value,
        target_table=config.target_table,
        trigger_endpoint=trigger_endpoint(config),
        accepts_date=trigger_accepts_date(config),
        force_on_run=config.force_on_run,
        cron_job=config.cron_job_name,
        depends_on=list(config.depends_on),
        allow_concurrent=config.allow_concurrent,
        espn_gated=config.espn_gated,
        earliest_run_time_cst=(
            config.earliest_run_time_cst.strftime("%H:%M") if config.earliest_run_time_cst else None
        ),
        # As trigger_pre_game resolves it.
        pre_game_window_minutes=(
            (config.pre_game_window_minutes or settings.pre_game_window_minutes) if pre_game else None
        ),
        is_running=is_running,
    )


@router.get("/quality", response_model=QualityChecksResponse)
async def get_quality(_: None = Security(signed_in)) -> QualityChecksResponse:
    """Every check as it is defined: what it asserts, the table and pipelines it guards, its SQL."""
    checks = [quality_check_info(check) for check in CORE_SQL_CHECKS]
    return QualityChecksResponse(status="success", message=f"{len(checks)} checks", data=checks)


@router.get("/players", response_model=PlayerNamesResponse)
async def get_player_names(
    ids: list[int] = Query(max_length=100, description="Their NBA ids"),
    _: None = Security(signed_in),
) -> PlayerNamesResponse:
    """The names of these players, by id. What our services measure says ids only."""
    names = await run_in_db_thread(_player_names, ids)
    return PlayerNamesResponse(status="success", message=f"{len(names)} players", data=names)


def _player_names(ids: list[int]) -> dict[int, str]:
    """Runs synchronously — caller must wrap in run_in_db_thread."""
    return dict(Player.select(Player.id, Player.name).where(Player.id.in_(ids)).tuples())


def table_writers() -> dict[str, list[str]]:
    """Table -> the registered pipelines that write it, in registry order."""
    writers: dict[str, list[str]] = {}
    for name, cls in PIPELINE_REGISTRY.items():
        writers.setdefault(cls.config.target_table, []).append(name)
    return writers


def quality_check_info(check: SQLQualityCheck) -> QualityCheckInfo:
    """A check's definition as the page shows it. A timing check watches one
    pipeline; any other check judges tables, so its pipelines are the writers
    of the table it guards and of the tables it compares that one against."""
    if check.pipeline:
        pipelines = [check.pipeline]
    else:
        writers = table_writers()
        pipelines = list(dict.fromkeys(
            name
            for table in (check.table, *check.against)
            for name in writers.get(table, [])
        ))
    return QualityCheckInfo(
        name=check.name,
        severity=check.severity,
        group=check.group,
        table=check.table,
        against=list(check.against),
        pipelines=pipelines,
        failure_message=check.failure_message,
        sql=textwrap.dedent(check.sql).strip(),
    )
