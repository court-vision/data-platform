"""The questions about a league go to ESPN over connections that stay open, each with its own sign-in alone."""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest
from circuitbreaker import CircuitBreakerMonitor

from cv_core.resilience import ClientError, NetworkError, ServerError
from sources import espn
from sources.espn import ESPNExtractor, ProviderAuthError

pytestmark = pytest.mark.unit


class Espn(BaseHTTPRequestHandler):
    """Tells a league as changed once, sets a cookie on every answer, and refuses the sign-in `expired`. Ends the connections
    in `hang_up_on` at their next question."""

    protocol_version = "HTTP/1.1"       # connections stay open

    def do_GET(self):
        self.server.heard.append((self.path, self.headers["Cookie"], self.client_address))
        if self.server.hang_up_on.pop(self.client_address, False):
            self.close_connection = True        # and no answer
            return
        stands = self.headers["If-None-Match"] == '"1"'
        body = b"" if stands else b'{"id": 555}'
        self.send_response(401 if "expired" in self.headers["Cookie"] else 304 if stands else 200)
        self.send_header("ETag", '"1"')
        self.send_header("Set-Cookie", "espn_s2=theirs; Path=/")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture(autouse=True)
def circuit():
    """Closed again after each test: the failures here are nobody else's."""
    yield
    CircuitBreakerMonitor.get("espn_api")._CircuitBreaker__call_succeeded()


@pytest.fixture
def server(monkeypatch):
    with ThreadingHTTPServer(("127.0.0.1", 0), Espn) as server:
        server.daemon_threads = True
        server.heard, server.hang_up_on = [], {}
        threading.Thread(target=server.serve_forever, daemon=True).start()
        monkeypatch.setattr(espn, "ESPN_FANTASY_ENDPOINT", f"http://127.0.0.1:{server.server_port}/{{}}/{{}}")
        with espn.leagues_client() as client:
            monkeypatch.setattr(espn, "_leagues", client)
            yield server
        server.shutdown()


def test_one_connection_serves_them_all_and_no_sign_in_goes_with_the_next(server):
    ask = ESPNExtractor().ask_league
    first = ask(555, "mine", "{1}", 2027, ("mTeam", "mMatchup"), 67)
    assert (first.payload, first.etag) == ({"id": 555}, '"1"')
    assert ask(555, "yours", "{2}", 2027, ("mTeam",), etag=first.etag).payload is None
    with pytest.raises(ProviderAuthError):
        ask(555, "expired", "{3}", 2027, ("mTeam",))
    ask(555, "", "", 2027, ("mTeam",))

    paths, sign_ins, connections = zip(*server.heard)
    assert paths[:2] == ("/2027/555?view=mTeam&view=mMatchup&scoringPeriodId=67", "/2027/555?view=mTeam")
    assert sign_ins == ("espn_s2=mine; SWID={1}", "espn_s2=yours; SWID={2}", "espn_s2=expired; SWID={3}", "espn_s2=; SWID=")
    assert len(set(connections)) == 1
    assert not [*espn._leagues.cookies.jar]         # none is kept, for whichever of ESPN's hosts


def test_a_kept_connection_that_espn_has_ended_is_no_failure(server):
    """Not for the circuit either, or the looks at five leagues that use one each would stop all looks for a minute."""
    ask = ESPNExtractor().ask_league_once
    ask(555, "mine", "{1}", 2027, ("mTeam",))
    kept = server.heard[0][2]
    server.hang_up_on[kept] = True
    assert ask(555, "mine", "{1}", 2027, ("mTeam",)).payload == {"id": 555}
    assert [connection == kept for *_, connection in server.heard] == [True, True, False]
    assert CircuitBreakerMonitor.get("espn_api").failure_count == 0


def answers(monkeypatch, handler) -> None:
    """ESPN answers this way."""
    monkeypatch.setattr(espn, "_leagues", espn.leagues_client(httpx.MockTransport(handler)))


def raises(error: Exception):
    def handler(_request):
        raise error
    return handler


@pytest.mark.parametrize("handler, error, status", [
    (lambda _: httpx.Response(404, json={"messages": ["League 555 doesn't exist"]}), ClientError, 404),
    (lambda _: httpx.Response(503), ServerError, 503),
    (lambda _: httpx.Response(200, text="<html>Back soon</html>"), ServerError, 200),
    (raises(httpx.ReadTimeout("slow")), NetworkError, None),
    (raises(httpx.RemoteProtocolError("closed")), NetworkError, None),
    (raises(httpx.TooManyRedirects("round and round")), NetworkError, None),
])
def test_whatever_keeps_espn_from_answering_is_an_error_its_callers_know(monkeypatch, handler, error, status):
    answers(monkeypatch, handler)
    with pytest.raises(error) as failed:
        ESPNExtractor().ask_league_once(555, "mine", "{1}", 2027, ("mTeam",))
    assert getattr(failed.value, "status_code", None) == status
