"""
The public port (data.courtvision.dev): the ops dashboard's routes, each behind the page's own sign-in, and nothing that
the token our services share opens. What the page's buttons set off goes on to the private server with that token, which
no browser gets to see (api/v1/by_hand.py).
"""

import os
import re
import time

import httpx
import pytest
from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient
from pydantic import SecretStr

import main_public
from api.v1 import by_hand
from core import db_middleware
from core.dashboard_auth import COOKIE, LASTS, dashboard_key, new_session
from core.settings import settings
from tests.dashboard_sign_in import signed_in

pytestmark = pytest.mark.api

SHARED = {"Authorization": f"Bearer {os.environ['PIPELINE_API_TOKEN']}"}
SIGN_IN, SIGN_OUT = "/v1/dashboard/sign-in", "/v1/dashboard/sign-out"
# No sign-in asked: the two that make and end one, an old bookmark's redirect to the page, and Railway's webhook, which
# has a token of its own
OPEN = {SIGN_IN, SIGN_OUT, "/v1/dashboard", "/v1/webhooks/railway"}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(db_middleware, "needs_db", lambda path: False)
    return TestClient(main_public.app, base_url="https://data.courtvision.dev", raise_server_exceptions=False)


def _asks():
    """(method, path) of every /v1 route on the public port, its parameters filled in."""
    for route in iter_route_contexts(main_public.app.routes):
        if route.path.startswith("/v1") and route.path not in OPEN:
            for method in sorted((route.methods or set()) - {"HEAD", "OPTIONS"}):
                yield method, re.sub(r"\{[^}]+\}", "1", route.path)


def test_every_route_of_the_page_asks_for_the_sign_in(client):
    asks = list(_asks())
    assert len(asks) > 30, "the route walk is broken"
    served = {method + path: client.request(method, path, headers=SHARED).status_code for method, path in asks}
    assert set(served.values()) == {401}, served


def test_nothing_the_services_ask_each_other_is_on_the_public_port(client):
    paths = {route.path for route in iter_route_contexts(main_public.app.routes)}
    assert not [path for path in paths if "internal" in path]
    for path in ("/v1/internal/pipelines/post-game", "/v1/internal/flows/lineups/write"):
        assert client.post(path, headers=SHARED).status_code in (404, 405)


def test_the_key_buys_a_cookie_that_no_script_can_read(client):
    answer = client.post(SIGN_IN, json={"key": f" {dashboard_key()}\n"})
    assert answer.status_code == 200, answer.text
    cookie = answer.headers["set-cookie"]
    assert cookie.startswith(f"{COOKIE}=") and dashboard_key() not in cookie
    assert {"HttpOnly", "Secure", "SameSite=strict", "Path=/", f"Max-Age={int(LASTS.total_seconds())}"} <= {
        part.strip() for part in cookie.split(";")}
    assert "Domain" not in cookie    # `__Host-`: this host's alone

    # the client keeps it, as a browser does, until the page signs out
    known = client.post("/v1/dashboard/pipelines/no_such/run")
    assert known.status_code == 404
    assert client.post(SIGN_OUT).status_code == 200
    assert client.post("/v1/dashboard/pipelines/no_such/run").status_code == 401


@pytest.mark.parametrize("key", ["", "not the key", os.environ["PIPELINE_API_TOKEN"], "é" * 40])
def test_any_other_key_is_refused(client, key):
    answer = client.post(SIGN_IN, json={"key": key})
    assert answer.status_code == 401 and "set-cookie" not in answer.headers


def test_a_key_that_is_no_text_is_refused_like_any_other(client):
    half = client.post(SIGN_IN, content=b'{"key": "\\ud800"}', headers={"Content-Type": "application/json"})
    assert half.status_code == 401


@pytest.mark.parametrize("key,says", [(None, "is not set"), ("  ", "is not set"), ("short", "is shorter than 32")])
def test_without_a_key_worth_the_name_nobody_signs_in(client, monkeypatch, key, says):
    before = signed_in()
    monkeypatch.setattr(settings, "dashboard_key", key and SecretStr(key))
    for answer in (client.post(SIGN_IN, json={"key": key or ""}), client.post("/v1/dashboard/engine/reprice", headers=before)):
        assert answer.status_code == 503 and says in answer.json()["message"]


def _with(session: str) -> dict[bytes, bytes]:
    return {b"Cookie": f"{COOKIE}={session}".encode()}


def test_a_sign_in_ends_with_its_time_and_with_the_key(client, monkeypatch):
    def refused(session: str) -> bool:
        return client.post("/v1/dashboard/pipelines/no_such/run", headers=_with(session)).status_code == 401

    good = new_session(dashboard_key())
    until, _, signature = good.partition(".")
    assert not refused(good)
    assert refused(f"{int(until) + 1}.{signature}") and refused(until) and refused(f".{signature}")
    assert refused("é.é")

    now = time.time()
    monkeypatch.setattr("core.dashboard_auth.time.time", lambda: now + LASTS.total_seconds() + 5)
    assert refused(good)
    monkeypatch.undo()
    monkeypatch.setattr(db_middleware, "needs_db", lambda path: False)
    monkeypatch.setattr(settings, "dashboard_key", SecretStr("another key, of thirty-two letters or more"))
    assert refused(good)


@pytest.mark.parametrize("site,taken", [("same-origin", True), ("none", True), ("same-site", False), ("cross-site", False)])
def test_a_page_on_another_site_cannot_use_the_sign_in(client, site, taken):
    """courtvision.dev is the same site as this one, so its pages' requests carry the cookie: the browser says so."""
    asked = client.post("/v1/dashboard/pipelines/no_such/run", headers={**signed_in(), "Sec-Fetch-Site": site})
    assert asked.status_code == (404 if taken else 403)
    assert client.post(SIGN_OUT, headers={"Sec-Fetch-Site": site}).status_code == (200 if taken else 403)


def test_no_other_origin_may_read_an_answer(client):
    ask = {"Origin": "https://www.courtvision.dev", "Access-Control-Request-Method": "POST"}
    assert "access-control-allow-origin" not in client.options(SIGN_IN, headers=ask).headers
    assert "access-control-allow-origin" not in client.post(SIGN_OUT, headers={"Origin": ask["Origin"]}).headers


@pytest.fixture
def private(monkeypatch):
    """The private server, played: what it was asked, and what it answers."""
    class Private:
        asked: list[httpx.Request] = []
        answer = httpx.Response(200, json={"status": "success", "message": "It ran", "data": None})

        def __call__(self, request: httpx.Request) -> httpx.Response:
            self.asked.append(request)
            if isinstance(self.answer, Exception):
                raise self.answer
            return self.answer

    played, real = Private(), httpx.AsyncClient
    played.asked = []
    monkeypatch.setattr(by_hand.httpx, "AsyncClient", lambda **how: real(transport=httpx.MockTransport(played), **how))
    return played


@pytest.mark.parametrize("asked,sent", [
    ("pipelines/player_game_stats/run", "/v1/internal/pipelines/daily-player-stats"),
    ("pipelines/player_game_stats/run?date=2026-11-15", "/v1/internal/pipelines/daily-player-stats?date=2026-11-15"),
    ("pipelines/availability/run?force=true", "/v1/internal/pipelines/availability?force=true"),
    ("quality/run", "/v1/internal/quality/run?triggered_by=dashboard"),
    ("engine/reprice", "/v1/internal/engine/reprice"),
])
def test_a_button_is_the_private_servers_work(client, private, asked, sent):
    answer = client.post(f"/v1/dashboard/{asked}", headers=signed_in())
    assert answer.status_code == 200 and answer.json()["message"] == "It ran"
    [request] = private.asked
    assert request.method == "POST" and str(request.url) == f"http://[::1]:{settings.private_port}{sent}"
    assert request.headers["authorization"] == SHARED["Authorization"]
    assert "cookie" not in request.headers


def test_what_the_private_server_refuses_reaches_the_page_as_it_said_it(client, private):
    private.answer = httpx.Response(409, json={"status": "error", "message": "It is running", "error_code": "CONFLICT"})
    answer = client.post("/v1/dashboard/engine/reprice", headers=signed_in())
    assert answer.status_code == 409 and answer.json()["message"] == "It is running"


@pytest.mark.parametrize("answer,says", [
    (httpx.Response(403), "refused the data platform's own token"),
    (httpx.ConnectError("refused"), "didn't answer"),
])
def test_trouble_with_the_private_server_is_never_the_sign_ins(client, private, answer, says):
    """A 401 or a 403 would send the person to sign in again, for nothing."""
    private.answer = answer
    got = client.post("/v1/dashboard/engine/reprice", headers=signed_in())
    assert got.status_code == 502 and says in got.json()["message"]


def test_a_pipeline_that_is_not_there_or_a_bad_date_asks_nothing(client, private):
    assert client.post("/v1/dashboard/pipelines/no_such/run", headers=signed_in()).status_code == 404
    assert client.post("/v1/dashboard/pipelines/player_game_stats/run?date=soon", headers=signed_in()).status_code == 422
    assert private.asked == []
