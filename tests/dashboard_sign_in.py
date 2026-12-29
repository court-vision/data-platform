"""Signed in to the ops dashboard, for the tests that ask its routes: the headers a browser would send."""

from core.dashboard_auth import COOKIE, dashboard_key, new_session


def signed_in() -> dict[str, str]:
    return {"Cookie": f"{COOKIE}={new_session(dashboard_key())}"}
