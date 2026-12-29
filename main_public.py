"""
Court Vision Data Platform — Public Interface

Serves the pipeline monitoring dashboard on a public-facing port
(0.0.0.0:$PORT): the React app at / (core/spa.py) and, beside it, the routes
the dashboard calls, all token-authed: its status API, the projections editor,
the latency page, the metrics page, the website page, the availability
scorecard, the AI spend page, the pipeline triggers, the quality checks and the
engine's reprice. Live routes, cron reporting and the API docs stay on the
private port (::8001) only.

Started alongside main.py by entrypoint.sh. `GET /health` here also probes
the private process, so the watcher (which only asks this port) notices when
the pipeline server is down. `GET /ping` here is Railway's health check: whether
both processes are up, and nothing about the database.
"""

# Apply NBA API patch early, before nba_api imports elsewhere
import utils.patches  # noqa: F401 - imported for side effect (patches nba_api)

import asyncio
import time
from contextlib import asynccontextmanager

import httpx  # noqa: TID251 asks the private app whether it is up
import metrics_client
from metrics_client.asgi import QUIET, Timed
from fastapi import FastAPI
from fastapi.responses import JSONResponse

from cv_core.correlation_middleware import RequestContextMiddleware
from core.db_middleware import DatabaseMiddleware
from core.health import health_response
from cv_core.logging import setup_logging, get_logger
from core.middleware import setup_middleware
from core.settings import settings
from core.spa import DIST, EVERY_PATH, mount_dashboard
from core.telemetry import init_sentry
from db.base import close_db, init_db
from services import database_hardware  # noqa: F401 - so that both processes say the same metrics (services/price_checks.py)
from api.v1 import ai_spend, availability, dashboard, engine, latency, metrics, model_scores, pipelines, projections, quality, webhooks, website

# Sentry must be initialised before the app exists so its ASGI integration wraps it.
# No SENTRY_DSN (dev, tests) -> nothing happens.
init_sentry(settings, process="public")

PRIVATE_HEALTH_TIMEOUT_S = 2.0


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging(
        log_level=settings.log_level,
        json_format=settings.log_format == "json",
        service_name=settings.service_name,
        version=settings.version,
    )
    log = get_logger()
    log.info("public_interface_starting", service=settings.service_name, process="public",
             version=settings.version, environment=settings.environment)

    init_db()
    log.info("public_database_initialized")

    if DASHBOARD_MOUNTED:
        log.info("dashboard_mounted", path=str(DIST))
    else:
        log.warning("dashboard_dist_missing", path=str(DIST))

    metrics_client.start("data-platform", url=settings.metrics_url,
                         token=settings.metrics_token.get_secret_value() if settings.metrics_token else None)
    yield

    await asyncio.to_thread(metrics_client.stop, 5)  # what is still queued goes out now
    close_db()
    log.info("public_interface_stopped")


app = FastAPI(
    title="Court Vision Data Platform",
    description="Pipeline monitoring dashboard",
    version="1.0.0",
    lifespan=lifespan,
    # No API docs on the public interface. openapi_url too: /openapi.json alone
    # lists every trigger route. app.openapi() still builds the schema offline
    # (scripts/export_openapi.py).
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)

# Middlewares (order matters: the last one added is the outermost)
app.add_middleware(RequestContextMiddleware)  # correlation id + one http_request log line
app.add_middleware(DatabaseMiddleware)        # per-request connection on the loop thread
setup_middleware(app)                         # exception handlers + CORS
app.add_middleware(Timed, quiet={*QUIET, EVERY_PATH})     # how long each request took, all of the above included

# Dashboard + pipeline triggers (triggers are token-authed via verify_pipeline_token)
app.include_router(dashboard.router, prefix="/v1")
app.include_router(projections.router, prefix="/v1")
app.include_router(latency.router, prefix="/v1")
app.include_router(metrics.router, prefix="/v1")
app.include_router(website.router, prefix="/v1")
app.include_router(availability.router, prefix="/v1")
app.include_router(ai_spend.router, prefix="/v1")
app.include_router(model_scores.router, prefix="/v1")
app.include_router(pipelines.router, prefix="/v1/internal")
app.include_router(quality.router, prefix="/v1/internal")
app.include_router(engine.router, prefix="/v1/internal")
# Railway's project webhook (deploys that failed, crashed or ran out of memory) -> ops alerts
app.include_router(webhooks.router, prefix="/v1")


async def private_server_check(path: str = "/health") -> dict:
    """`GET /health` (or `path`) on the private process (main.py) from this one."""
    url = httpx.URL(settings.private_health_url).copy_with(path=path)
    started = time.perf_counter()
    try:
        response = await asyncio.to_thread(httpx.get, url, timeout=PRIVATE_HEALTH_TIMEOUT_S)
    except httpx.TimeoutException as exc:
        return {"ok": False, "error": type(exc).__name__, "timed_out": True}
    except Exception as exc:
        return {"ok": False, "error": type(exc).__name__}
    latency_ms = round((time.perf_counter() - started) * 1000, 1)
    ok = response.status_code == 200
    result = {"ok": ok, "latency_ms": latency_ms, "status_code": response.status_code}
    if not ok:
        result["error"] = f"HTTP {response.status_code}"
    return result


# Liveness of the service, and Railway's health check: this process answers, and the private one is up. A new
# build takes over only once it is. Railway goes on asking, and restarts a container that keeps failing, so this
# must not fail with the database: a restart doesn't bring Postgres back, and would cut off whatever is running.
# Hence a slow private process counts as up. It takes no connections before it has started, and while Postgres
# hangs, each request there holds its event loop for as long as a connect may take (core/db_middleware.py).
@app.get("/ping")
async def ping():
    private = await private_server_check("/ping")
    if not private["ok"] and not private.get("timed_out"):
        return JSONResponse({"message": "The private server doesn't answer", **private}, status_code=503)
    return {"message": "Pong!"}


# Readiness for the whole service: this process's database + the private pipeline server.
@app.get("/health")
async def health():
    return await health_response({"private_server": await private_server_check()})


# The React dashboard at / — last, because its fallback route matches every
# path. Without a build (tests, a Python-only checkout) / keeps its JSON reply,
# out of the schema so the export does not depend on whether dist/ exists.
DASHBOARD_MOUNTED = mount_dashboard(app)
if not DASHBOARD_MOUNTED:

    @app.get("/", include_in_schema=False)
    async def root():
        return {"message": "Court Vision Data Platform"}
