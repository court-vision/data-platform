"""
Court Vision Data Platform

Standalone ETL service that runs all data pipelines for the Court Vision
fantasy basketball platform. Triggered by gofer instances and writes
to the shared PostgreSQL database via Railway's private network.

No user-facing routes — this service is only called by gofer.

Usage:
    uvicorn main:app --host 0.0.0.0 --port 8001
"""

# Apply NBA API patch early, before any nba_api imports elsewhere
import utils.patches  # noqa: F401 - imported for side effect (patches nba_api)

import asyncio
import logging
from contextlib import asynccontextmanager

import metrics_client
from fastapi import FastAPI
from metrics_client import hardware
from metrics_client.asgi import QUIET, Timed, when_asked

from core.middleware import setup_middleware
from core.db_middleware import DatabaseMiddleware
from cv_core.correlation_middleware import RequestContextMiddleware
from core.health import health_response
from cv_core.logging import setup_logging, get_logger
from core.settings import settings
from core.telemetry import init_sentry
from db.base import init_db, close_db
from cv_core.schedule_service import assert_calendar_available
from services import database_hardware
from services.cut_runs import close_cut_runs
from api.v1 import pipelines, dashboard, latency, metrics, projections, quality, cron, availability, ai_spend, model_scores, night_prices, live_plays, flows, engine, website

# Sentry must be initialised before the app exists so its ASGI integration wraps it.
# No SENTRY_DSN (dev, tests) -> nothing happens.
init_sentry(settings, process="private")


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging(
        log_level=settings.log_level,
        json_format=settings.log_format == "json",
        service_name=settings.service_name,
        version=settings.version,
    )
    # A line for every request of its own: a league that somebody has open is two of them every ten seconds
    logging.getLogger("httpx").setLevel(logging.WARNING)
    log = get_logger()
    log.info("application_starting", service=settings.service_name, process="private",
             version=settings.version, environment=settings.environment)

    init_db()
    log.info("database_initialized")

    # The season's fantasy calendar ships in the pinned cv-core (cv_core/calendars/
    # schedule{yy}-{yy}.json + matchupsPerDay{yy}-{yy}.json). Warn rather than fail: most pipelines don't
    # need it, and the ones that do raise a clear FileNotFoundError when they run.
    try:
        assert_calendar_available()
    except FileNotFoundError as e:
        log.warning("calendar_unavailable", season=settings.nba_season, error=str(e))

    close_cut_runs()

    # Each of the two processes sends its own points to the metrics proxy
    metrics_client.start("data-platform", url=settings.metrics_url,
                         token=settings.metrics_token.get_secret_value() if settings.metrics_token else None)
    yield

    await asyncio.to_thread(metrics_client.stop, 5)  # what is still queued goes out now
    close_db()
    log.info("application_stopped")


app = FastAPI(
    title="Court Vision Data Platform",
    description="ETL pipeline service for Court Vision fantasy basketball analytics",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

# Middlewares (order matters: the last one added is the outermost)
app.add_middleware(RequestContextMiddleware)  # correlation id + one http_request log line
app.add_middleware(DatabaseMiddleware)        # per-request connection on the loop thread
setup_middleware(app)                         # exception handlers + CORS
app.add_middleware(Timed, quiet={*QUIET, "/hardware/database"})       # how long each request took, all of the above included

# Routes
app.include_router(pipelines.router, prefix="/v1/internal")
app.include_router(quality.router, prefix="/v1/internal")
app.include_router(night_prices.router, prefix="/v1/internal")
app.include_router(live_plays.router, prefix="/v1/internal")
app.include_router(flows.router, prefix="/v1/internal")
app.include_router(engine.router, prefix="/v1/internal")
app.include_router(cron.router, prefix="/v1/internal")
app.include_router(dashboard.router, prefix="/v1")
app.include_router(projections.router, prefix="/v1")
app.include_router(latency.router, prefix="/v1")
app.include_router(metrics.router, prefix="/v1")
app.include_router(website.router, prefix="/v1")
app.include_router(availability.router, prefix="/v1")
app.include_router(ai_spend.router, prefix="/v1")
app.include_router(model_scores.router, prefix="/v1")


@app.get("/")
async def root():
    return {"message": "Court Vision Data Platform"}


# Liveness only; never touches the database
@app.get("/ping")
async def ping():
    return {"message": "Pong!"}


# Readiness: database + calendar. 503 "degraded" when the database is unreachable.
@app.get("/health")
async def health():
    return await health_response()


# How much memory and processor this service's container takes, and Postgres's: gofer's clock says when to look
app.add_route("/hardware", when_asked(hardware.look), methods=["POST"])
app.add_route("/hardware/database", when_asked(database_hardware.look), methods=["POST"])
