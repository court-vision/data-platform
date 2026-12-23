"""
Per-request database connection.

Peewee's connection state is thread-local, so the connection must be opened
and released on the thread that runs the handlers: the event-loop thread
(all routes are `async def`, and the DB-touching dependencies are too).
Opening it here rather than letting handlers autoconnect means a dead
database is a clean 503 `DATABASE_UNAVAILABLE` envelope instead of a 500.

Blocking DB work that runs in a worker thread (`asyncio.to_thread`) does not
see this connection; wrap it in `db.connection_context()` — see
`db.base.run_in_db_thread`.

`PHYSICALLY_CLOSE` selects `manual_close()` (a fresh connection every request)
over `close()` (return to the pool). The data-platform returns connections to
the pool; a connection that died with a DB restart surfaces once as a 503
whose handler evicts it (`core.middleware.render_error`).
"""

from __future__ import annotations

from peewee import InterfaceError, OperationalError
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from cv_core.logging import get_logger
from core.middleware import render_error
from db.base import db

# Every route that reads the database lives under /v1. What is left needs none:
# liveness, health (which probes on its own thread), docs, and on the public
# app the React dashboard's files — which must still load when the database is
# down, since that is when someone opens the dashboard.
# tests/api/test_db_route_accounting.py fails a route added outside /v1.
DB_PATH_PREFIX = "/v1/"

# The /v1 routes that need no connection here, for the same reason: the
# dashboard's service cards (settings, plus the backend's /health over HTTP) and
# the old bookmark's redirect to the app. Behind a connect they would be a 503 in
# the very outage the cards' "degraded: database" line exists to report. Railway's
# webhook (public app only) reads the database only on the alert sender's worker
# thread, which opens its own connection: a deploy that crashed while Postgres is
# down must still reach the Discord webhook.
NO_DB_V1_PATHS = frozenset({"/v1/dashboard", "/v1/dashboard/services", "/v1/webhooks/railway"})


def needs_db(path: str) -> bool:
    return path.startswith(DB_PATH_PREFIX) and path not in NO_DB_V1_PATHS

PHYSICALLY_CLOSE = False


def release_connection() -> None:
    if db.is_closed():
        return
    try:
        if PHYSICALLY_CLOSE:
            db.manual_close()
        else:
            db.close()
    except Exception as exc:
        get_logger("db").warning("db_release_failed", error=type(exc).__name__)


class DatabaseMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        if not needs_db(request.url.path):
            return await call_next(request)

        try:
            db.connect(reuse_if_open=True)
        except (OperationalError, InterfaceError) as exc:
            return render_error(request, exc)

        try:
            return await call_next(request)
        finally:
            release_connection()
