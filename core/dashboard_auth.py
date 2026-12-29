"""
Who may use the ops dashboard (data.courtvision.dev): whoever signed in with its key.

The page has a key of its own, `DASHBOARD_KEY`. Nothing else takes it, and the page's routes take nothing else. The
pipeline token opens every service, a user's settings and roster with them, so it stays between services and never
reaches a browser.

Signing in (api/v1/sign_in.py) trades the key for a cookie, which no script can read and the browser sends to this host
alone. It holds until when it counts and a signature made with the key: nothing is stored, and a new key ends every
sign-in made with the old one.
"""

from __future__ import annotations

import hashlib
import hmac
import time
from datetime import timedelta
from typing import Optional

from fastapi import HTTPException, Request, Security
from fastapi.security import APIKeyCookie

from core.settings import settings

# `__Host-`: the browser takes it only over HTTPS (or from localhost), for this host and every path of it, so no other
# site of ours can set or read one.
COOKIE = "__Host-cv-dashboard"
LASTS = timedelta(days=90)
SHORTEST_KEY = 32

_cookie = APIKeyCookie(name=COOKIE, auto_error=False, description="Set by POST /v1/dashboard/sign-in")


def dashboard_key() -> str:
    """The page's key. 503 while there is none, or one that could be guessed."""
    key = settings.dashboard_key.get_secret_value().strip() if settings.dashboard_key else ""
    if len(key) < SHORTEST_KEY:
        says = f"is shorter than {SHORTEST_KEY} characters" if key else "is not set"
        raise HTTPException(status_code=503, detail=f"DASHBOARD_KEY {says} on the data platform, so nobody can sign in")
    return key


def _signature(key: str, until: str) -> str:
    return hmac.new(key.encode(), f"dashboard until {until}".encode(), hashlib.sha256).hexdigest()


def new_session(key: str) -> str:
    until = str(int(time.time() + LASTS.total_seconds()))
    return f"{until}.{_signature(key, until)}"


def _counts(session: str, key: str) -> bool:
    until, _, signature = session.partition(".")
    if not hmac.compare_digest(signature.encode(), _signature(key, until).encode()):
        return False
    return int(until) > time.time()     # signed by us, so it is a number


def from_the_page(request: Request) -> None:
    """403 for a request that another site's page made. The browser sends the cookie along with one from our other sites
    (courtvision.dev), and says here where it came from."""
    if request.headers.get("sec-fetch-site", "same-origin") not in ("same-origin", "none"):
        raise HTTPException(status_code=403, detail="Only the dashboard's own page may ask this")


async def signed_in(request: Request, session: Optional[str] = Security(_cookie)) -> None:
    """A route of the dashboard's: 401 without a sign-in that counts."""
    from_the_page(request)
    if not session or not _counts(session, dashboard_key()):
        raise HTTPException(status_code=401, detail="Sign in to the dashboard")
