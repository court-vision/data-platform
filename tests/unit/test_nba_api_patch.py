"""
`utils.patches`: what the curl_cffi replacement for nba_api's request does with
a bad stats.nba.com answer.

stats.nba.com answers HTTP 500 with an empty body often enough that a
14-season backfill took 60 pipeline runs: nba_api raised a JSONDecodeError and
nothing retried it. The patch re-asks, and a response that stays bad becomes a
`RetryableError` carrying the status code, which the extractors' `@with_retry`
retries. 4xx is not retried, and cdn.nba.com (the live endpoints) is untouched —
the live box score reads an empty body as "no data yet".

The re-asks share one budget: answers that are slow as well as bad must not be
multiplied by four under a trigger that runs inside its HTTP request.

cdn.nba.com requests go over kept connections (`TestKeptConnections`): the
live pipeline reads the same host every 5 s, and a connection per file was
most of what a run took. One that gets no answer is asked once more on a new
connection (`TestTheSecondAsk`): the proxy's entry nodes go silent now and then.
"""

import json
import threading
from datetime import date
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from circuitbreaker import CircuitBreakerMonitor
from nba_api.live.nba.library.http import NBALiveHTTP
from nba_api.stats.library.http import NBAStatsHTTP
from structlog.testing import capture_logs

from cv_core.resilience import NetworkError, RetryableError, ServerError
from pipelines.extractors.nba_api import NBAApiExtractor
from utils import patches

pytestmark = pytest.mark.unit

OK_BODY = json.dumps({
    "resource": "playerindex",
    "parameters": {},
    "resultSets": [{"name": "PlayerIndex", "headers": ["PERSON_ID"], "rowSet": [[1], [2]]}],
})


class FakeResponse:
    def __init__(self, status_code, text):
        self.status_code = status_code
        self.text = text


@pytest.fixture
def stats(monkeypatch):
    """
    Queue (status, body) answers for requests.get; records the URLs asked, the
    timeouts given and the pauses taken, on a clock that only they move.
    """

    class Wire:
        def __init__(self):
            self.answers = []
            self.urls = []
            self.timeouts = []
            self.sleeps = []
            self.latency = 0.0  # seconds every answer takes
            self.silent = 0  # the next requests that get no answer at all
            self.broken = []  # errors the next requests raise, one each
            self.started = self.now = 1000.0

        @property
        def elapsed(self):
            return self.now - self.started

        def get(self, url, **kwargs):
            self.urls.append(url)
            self.timeouts.append(kwargs["timeout"])
            # curl_cffi adds a (connect, read) pair up into the request's whole time.
            allowed = sum(kwargs["timeout"]) if isinstance(kwargs["timeout"], tuple) else kwargs["timeout"]
            if self.broken:
                raise self.broken.pop(0)
            if self.silent or self.latency > allowed:
                self.silent = max(0, self.silent - 1)
                self.now += allowed
                raise patches.requests.exceptions.Timeout("curl: (28) Operation timed out")
            self.now += self.latency
            # The last answer repeats, so "always 500" is one entry.
            status, text = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
            return FakeResponse(status, text)

        def sleep(self, seconds):
            self.sleeps.append(seconds)
            self.now += seconds

        # A kept session (cdn.nba.com) is the same wire; `sessions` counts the ones opened.
        def session(self):
            opened = KeptSession(self)
            self.sessions.append(opened)
            return opened

    class KeptSession:
        def __init__(self, wire):
            self.wire = wire
            self.closed = False
            self.gets = 0
            self.cookies = {}
            self.sent_cookies = []

        def get(self, url, **kwargs):
            assert not self.closed, "a closed session was used again"
            self.gets += 1
            self.sent_cookies.append(dict(self.cookies))
            response = self.wire.get(url, **kwargs)
            self.cookies["ak_bmsc"] = f"set-by-answer-{self.gets}"  # as a real session keeps Set-Cookie
            return response

        def close(self):
            self.closed = True

    wire = Wire()
    wire.sessions = []
    monkeypatch.setattr(patches.requests, "get", wire.get)
    monkeypatch.setattr(patches, "_new_session", wire.session)
    patches.close_kept_sessions()
    # `patches.time` is the time module itself, so this also takes the wait out
    # of tenacity's backoff in the extractor tests below.
    monkeypatch.setattr(patches.time, "sleep", wire.sleep)
    monkeypatch.setattr(patches.time, "monotonic", lambda: wire.now)
    yield wire
    patches.close_kept_sessions()


@pytest.fixture
def closed_circuit():
    """nba_api_circuit is process-wide state: start closed, leave closed."""
    breaker = CircuitBreakerMonitor.get("nba_api")
    breaker._CircuitBreaker__call_succeeded()
    yield breaker
    breaker._CircuitBreaker__call_succeeded()


def _send(endpoint="playerindex", **kwargs):
    return NBAStatsHTTP().send_api_request(endpoint=endpoint, parameters={"Season": "2026-27"}, **kwargs)


def test_good_response_is_one_request(stats):
    stats.answers = [(200, OK_BODY)]
    assert _send().get_dict()["resource"] == "playerindex"
    assert len(stats.urls) == 1 and stats.sleeps == []


def test_empty_500_is_asked_again(stats):
    stats.answers = [(500, ""), (500, ""), (200, OK_BODY)]
    assert _send().get_dict()["resource"] == "playerindex"
    assert len(stats.urls) == 3
    assert stats.sleeps == [1.0, 2.0]


def test_500_that_stays_is_a_retryable_error_with_the_status(stats):
    stats.answers = [(500, "")]
    with pytest.raises(ServerError) as exc:
        _send("leaguedashplayerstats")
    assert isinstance(exc.value, RetryableError)
    assert exc.value.status_code == 500
    assert "HTTP 500" in str(exc.value) and "empty body" in str(exc.value)
    assert "leaguedashplayerstats" in str(exc.value)
    assert len(stats.urls) == patches.STATS_ATTEMPTS
    assert stats.sleeps == [1.0, 2.0, 4.0]


def test_5xx_with_a_json_body_is_still_a_failure(stats):
    stats.answers = [(503, '{"message": "unavailable"}')]
    with pytest.raises(ServerError, match="HTTP 503"):
        _send()


@pytest.mark.parametrize("body,kind", [("", "an empty body"), ("   \n", "an empty body"), ("<html>blocked</html>", "a non-JSON body")])
def test_200_that_is_not_json_is_a_network_error(stats, body, kind):
    stats.answers = [(200, body)]
    with pytest.raises(NetworkError) as exc:
        _send()
    assert "HTTP 200" in str(exc.value) and kind in str(exc.value)
    assert len(stats.urls) == patches.STATS_ATTEMPTS


@pytest.mark.parametrize("status,body", [(400, "Season is required"), (403, ""), (404, "<html>not found</html>"), (429, "")])
def test_4xx_is_not_retried(stats, status, body):
    stats.answers = [(status, body)]
    data = _send()
    assert len(stats.urls) == 1 and stats.sleeps == []
    # Handed to nba_api as before: its own JSON error, which with_retry leaves alone.
    with pytest.raises(json.JSONDecodeError):
        data.get_dict()


def test_cdn_host_is_left_alone(stats):
    """The live box score's empty body means "no data yet" to the extractor, not an outage."""
    stats.answers = [(500, "")]
    data = NBALiveHTTP().send_api_request(endpoint="boxscore/boxscore_0022500001.json", parameters={})
    assert len(stats.urls) == 1 and stats.sleeps == []
    assert not data.valid_json()


def _live(endpoint="boxscore/boxscore_0022500001.json", **kwargs):
    return NBALiveHTTP().send_api_request(endpoint=endpoint, parameters={}, **kwargs)


def _together(stats, count):
    """`count` live requests, every one of them on the wire before any is answered."""
    on_the_wire = threading.Barrier(count, timeout=5)
    answer = stats.get

    def held(url, **kwargs):
        on_the_wire.wait()
        return answer(url, **kwargs)

    stats.get = held
    try:
        readers = [
            threading.Thread(target=_live, args=(f"boxscore/boxscore_002250000{n}.json",)) for n in range(count)
        ]
        for reader in readers:
            reader.start()
        for reader in readers:
            reader.join(timeout=5)
    finally:
        del stats.get


class TestKeptConnections:
    """cdn.nba.com is read every 30 s all night: its requests reuse their connections."""

    def test_the_next_request_reuses_the_session(self, stats):
        stats.answers = [(200, "{}")]
        for _ in range(3):
            _live()
        (session,) = stats.sessions
        assert session.gets == 3 and not session.closed

    def test_the_connection_is_kept_and_the_cookies_are_not(self, stats):
        """Each request goes out as a request of its own did: with no cookies from the answer before."""
        stats.answers = [(200, "{}")]
        for _ in range(3):
            _live()
        (session,) = stats.sessions
        assert session.sent_cookies == [{}, {}, {}]

    def test_stats_nba_com_keeps_a_connection_per_request(self, stats):
        stats.answers = [(200, OK_BODY)]
        _send()
        assert stats.sessions == [] and len(stats.urls) == 1

    def test_a_request_that_fails_does_not_put_its_session_back(self, stats):
        """Whatever state the connection was left in, the next request starts on a new one."""
        stats.answers = [(200, "{}")]
        stats.latency = 31.0
        with pytest.raises(patches.requests.exceptions.Timeout):
            _live()
        stats.latency = 0.0
        _live()

        first, second, fresh = stats.sessions
        assert first.closed and first.gets == 1
        assert second.closed and second.gets == 1
        assert fresh.gets == 1 and not fresh.closed

    def test_requests_at_the_same_time_each_have_their_own_session(self, stats):
        """A curl handle is one request at a time; the live pipeline reads a night's box scores together."""
        stats.answers = [(200, "{}")]
        _together(stats, 4)
        assert [session.gets for session in stats.sessions] == [1, 1, 1, 1]

        # And the next poll's four reads reuse those four.
        _together(stats, 4)
        assert [session.gets for session in stats.sessions] == [2, 2, 2, 2]

    def test_a_lone_request_takes_the_session_used_last(self, stats):
        """So a quiet stretch keeps one connection warm instead of cycling through cold ones."""
        stats.answers = [(200, "{}")]
        first, second = patches._new_session(), patches._new_session()
        patches._kept[None] = [first, second]
        _live()
        _live()
        assert (first.gets, second.gets) == (0, 2)

    def test_another_proxy_is_another_session(self, stats):
        """A curl handle keeps the proxy it was last given."""
        stats.answers = [(200, "{}")]
        _live()
        _live(proxy="http://user:pass@proxy.example:1001")
        _live()
        direct, proxied = stats.sessions
        assert (direct.gets, proxied.gets) == (2, 1)

    def test_no_more_than_the_shelf_holds_are_kept(self, stats, monkeypatch):
        """A burst opens the sessions it needs; the ones over CDN_KEPT are closed as they come back."""
        monkeypatch.setattr(patches, "CDN_KEPT", 2)
        stats.answers = [(200, "{}")]
        _together(stats, 3)
        assert sorted(session.closed for session in stats.sessions) == [False, False, True]

    def test_the_setting_turns_it_off(self, stats, monkeypatch):
        from core.settings import settings

        monkeypatch.setattr(settings, "nba_cdn_keep_connections", False)
        stats.answers = [(200, "{}")]
        _live()
        assert stats.sessions == [] and len(stats.urls) == 1


class TestTheReaskLog:
    """A bad answer that came good on a re-ask would otherwise leave no trace."""

    def test_each_reask_is_logged_with_what_was_wrong(self, stats):
        stats.answers = [(500, ""), (200, "<html>blocked</html>"), (200, OK_BODY)]
        with capture_logs() as logs:
            _send("leaguedashplayerstats")
        reasks = [entry for entry in logs if entry["event"] == "stats_reask"]
        assert [(e["attempt"], e["status_code"], e["wait"]) for e in reasks] == [(1, 500, 1.0), (2, 200, 2.0)]
        assert all(e["log_level"] == "warning" and e["endpoint"] == "leaguedashplayerstats" for e in reasks)
        assert "HTTP 500 with an empty body" in reasks[0]["error"]
        assert "non-JSON body" in reasks[1]["error"]

    def test_a_good_answer_logs_nothing(self, stats):
        stats.answers = [(200, OK_BODY)]
        with capture_logs() as logs:
            _send()
        assert logs == []

    def test_the_request_that_gives_up_is_not_logged_as_a_reask(self, stats):
        """with_retry logs the error that is raised; a re-ask line would promise a request that is not made."""
        stats.answers = [(500, "")]
        with capture_logs() as logs, pytest.raises(ServerError):
            _send()
        assert [entry["attempt"] for entry in logs] == [1, 2, 3]


class TestTheBudget:
    """One call's re-asks share STATS_BUDGET seconds, requests and pauses together."""

    def test_fast_bad_answers_get_every_reask(self, stats):
        stats.answers = [(500, "")]
        stats.latency = 0.5
        with pytest.raises(ServerError):
            _send()
        assert len(stats.urls) == patches.STATS_ATTEMPTS
        assert stats.sleeps == [1.0, 2.0, 4.0]

    def test_slow_bad_answers_are_not_asked_again_past_the_budget(self, stats):
        stats.answers = [(502, "<html>Bad Gateway</html>")]
        stats.latency = 9.0
        with pytest.raises(ServerError, match="HTTP 502"):
            _send()
        # 9 s + 1 s pause + 9 s: a third request could not start inside 20 s.
        assert len(stats.urls) == 2 and stats.sleeps == [1.0]
        assert stats.elapsed <= patches.STATS_BUDGET

    def test_a_reask_gets_what_is_left_of_the_budget_not_a_fresh_timeout(self, stats):
        stats.answers = [(500, "")]
        stats.latency = 6.0
        with pytest.raises(ServerError) as exc:
            _send()
        assert stats.timeouts == [30, 13.0, 5.0]
        # The third request was cut off at the deadline; the error is still the
        # answer that stayed bad, which with_retry retries and the circuit counts.
        assert exc.value.status_code == 500
        assert isinstance(exc.value.__cause__, patches.requests.exceptions.Timeout)
        assert stats.elapsed == patches.STATS_BUDGET

    def test_a_first_answer_slower_than_the_budget_is_not_asked_again(self, stats):
        stats.answers = [(500, "")]
        stats.latency = 25.0
        with pytest.raises(ServerError):
            _send()
        assert len(stats.urls) == 1 and stats.sleeps == []

    def test_no_reask_is_made_with_under_a_second_left(self, stats):
        """curl reads a timeout that rounds to 0 ms as "no timeout"."""
        stats.answers = [(500, "")]
        stats.latency = 18.5
        with pytest.raises(ServerError):
            _send()
        assert len(stats.urls) == 1 and stats.sleeps == []

    def test_a_shorter_timeout_from_the_caller_is_kept(self, stats):
        stats.answers = [(500, ""), (500, ""), (200, OK_BODY)]
        _send(timeout=5)
        assert stats.timeouts == [5, 5, 5]

    def test_a_timeout_on_the_first_request_is_raised_as_it_is(self, stats):
        stats.answers = [(200, OK_BODY)]
        stats.latency = 31.0
        with pytest.raises(patches.requests.exceptions.Timeout):
            _send()
        assert len(stats.urls) == 1 and stats.sleeps == []

    def test_the_cdn_request_has_no_part_in_it(self, stats):
        """A bad answer from cdn.nba.com is the caller's to read: one request, no pause."""
        stats.answers = [(500, "")]
        NBALiveHTTP().send_api_request(endpoint="scoreboard/todaysScoreboard_00.json", parameters={}, timeout=10)
        assert len(stats.urls) == 1 and stats.sleeps == []


class TestTheSecondAsk:
    """
    A cdn.nba.com request that gets no answer is asked once more, on a new connection.

    On the night of 2026-11-11 a kept tunnel through a proxy node that had gone
    silent held its request for the whole 30 s, five times: five failed runs,
    each a minute without new stats.
    """

    FIRST = (patches.CDN_CONNECT_TIMEOUT, patches.CDN_ANSWER_TIMEOUT)
    FIRST_SECONDS = patches.CDN_CONNECT_TIMEOUT + patches.CDN_ANSWER_TIMEOUT

    def test_the_first_ask_gets_seconds_not_the_callers_thirty(self, stats):
        """And the connection its own few: libcurl gives a first address that is silent half of them."""
        stats.answers = [(200, "{}")]
        _live()
        assert stats.timeouts == [self.FIRST]

    def test_a_kept_connection_that_went_silent_is_asked_again_on_a_new_one(self, stats):
        stats.answers = [(200, '{"game": {"gameId": "0022500001"}}')]
        _live()
        stats.silent = 1
        data = _live()

        assert data.get_dict() == {"game": {"gameId": "0022500001"}}
        silent, fresh = stats.sessions
        assert silent.closed and silent.gets == 2
        assert fresh.gets == 1 and not fresh.closed
        assert stats.elapsed == self.FIRST_SECONDS

    def test_the_second_ask_gets_what_is_left_of_the_callers_timeout(self, stats):
        """So the call takes no longer than it did as one request."""
        stats.answers = [(200, "{}")]
        stats.silent = 1
        _live()
        assert stats.timeouts == [self.FIRST, (patches.CDN_CONNECT_TIMEOUT, 30 - self.FIRST_SECONDS - patches.CDN_CONNECT_TIMEOUT)]

        stats.timeouts.clear()
        stats.silent = 1
        _live(timeout=10)
        assert [sum(pair) for pair in stats.timeouts] == [self.FIRST_SECONDS, 10 - self.FIRST_SECONDS]

    def test_the_second_ask_leaves_the_shelf_alone(self, stats):
        """The next kept session may go through the same silent node."""
        stats.answers = [(200, "{}")]
        below, top = patches._new_session(), patches._new_session()
        patches._kept[None] = [below, top]
        stats.silent = 1
        _live()

        fresh = stats.sessions[-1]
        assert top.closed and top.gets == 1
        assert below.gets == 0 and not below.closed
        assert fresh.gets == 1 and patches._kept[None] == [below, fresh]

    def test_two_asks_with_no_answer_fail_the_call_within_its_timeout(self, stats):
        stats.answers = [(200, "{}")]
        stats.latency = 31.0
        with pytest.raises(patches.requests.exceptions.Timeout):
            _live()
        assert len(stats.urls) == 2 and stats.elapsed == 30
        assert all(session.closed for session in stats.sessions)

    @pytest.mark.parametrize(
        "error",
        [
            patches.requests.exceptions.ConnectionError("curl: (7) Failed to connect"),
            patches.requests.exceptions.ProxyError("curl: (56) CONNECT tunnel failed, response 417"),
            patches.requests.exceptions.HTTPError("curl: (16) "),
            patches.requests.exceptions.IncompleteRead("curl: (18) transfer closed with outstanding read data remaining"),
        ],
    )
    def test_a_connection_that_failed_is_asked_again_too(self, stats, error):
        """Every failure of the week before 2026-11-11 was one of these or a timeout."""
        stats.answers = [(200, "{}")]
        stats.broken = [error]
        _live()
        assert len(stats.urls) == 2

    def test_an_answer_is_never_asked_again(self, stats):
        """403 before the box score exists, an empty 200 between quarters: the extractor reads those itself."""
        for answer in [(403, "<html>denied</html>"), (200, ""), (500, "")]:
            stats.urls.clear()
            stats.answers = [answer]
            _live()
            assert len(stats.urls) == 1

    def test_an_error_that_is_not_the_wires_is_raised_at_once(self, stats):
        stats.answers = [(200, "{}")]
        stats.broken = [patches.requests.exceptions.InvalidURL("curl: (3) URL using bad/illegal format")]
        with pytest.raises(patches.requests.exceptions.InvalidURL):
            _live()
        assert len(stats.urls) == 1

    def test_no_second_ask_with_under_a_second_left(self, stats):
        stats.answers = [(200, "{}")]
        stats.silent = 1
        with pytest.raises(patches.requests.exceptions.Timeout):
            _live(timeout=self.FIRST_SECONDS + 0.5)
        assert len(stats.urls) == 1

    def test_a_shorter_timeout_from_the_caller_is_the_first_asks_whole_time(self, stats):
        stats.answers = [(200, "{}")]
        _live(timeout=2)
        assert stats.timeouts == [(2, 0)]

    def test_the_second_ask_is_logged_with_what_the_first_cost(self, stats):
        stats.answers = [(200, "{}")]
        stats.silent = 1
        with capture_logs() as logs:
            _live()
            _live()
        (entry,) = logs
        assert entry["event"] == "cdn_reask" and entry["log_level"] == "warning"
        assert entry["endpoint"] == "boxscore/boxscore_0022500001.json"
        assert (entry["waited"], entry["error_type"]) == (self.FIRST_SECONDS, "Timeout")

    def test_it_is_made_without_kept_connections_too(self, stats, monkeypatch):
        """A new connection can meet a silent node as well; that was the 15 s run before connections were kept."""
        from core.settings import settings

        monkeypatch.setattr(settings, "nba_cdn_keep_connections", False)
        stats.answers = [(200, "{}")]
        stats.silent = 1
        _live()
        assert stats.sessions == [] and len(stats.urls) == 2

    def test_stats_nba_com_is_asked_as_before(self, stats):
        stats.answers = [(200, OK_BODY)]
        _send()
        assert stats.timeouts == [30]

    def test_the_extractor_gets_its_box_score(self, stats, closed_circuit):
        """Under the real method: the run that failed on 2026-11-11 reads its game, a few seconds late."""
        stats.answers = [(200, '{"game": {"gameId": "0022600217"}}')]
        stats.silent = 1
        game = NBAApiExtractor().get_live_box_score("0022600217")
        assert game == {"gameId": "0022600217"}
        assert len(stats.urls) == 2 and stats.sleeps == []
        assert closed_circuit.failure_count == 0


class TestThroughTheExtractor:
    """The patch under a real extractor method: @with_retry outside, nba_api_circuit inside."""

    def test_a_burst_of_500s_is_ridden_out_without_touching_the_circuit(self, stats, closed_circuit):
        stats.answers = [(500, "")] * 3 + [(200, OK_BODY)]
        rows = NBAApiExtractor().get_player_index("2026-27")
        assert [r["PERSON_ID"] for r in rows] == [1, 2]
        assert len(stats.urls) == 4
        assert closed_circuit.failure_count == 0 and closed_circuit.closed

    def test_with_retry_retries_a_call_that_stayed_bad(self, stats, closed_circuit):
        stats.answers = [(500, "")] * patches.STATS_ATTEMPTS + [(200, OK_BODY)]
        rows = NBAApiExtractor().get_player_index("2026-27")
        assert len(rows) == 2
        assert len(stats.urls) == patches.STATS_ATTEMPTS + 1
        # One failed call, then a success: the count is back to zero.
        assert closed_circuit.failure_count == 0 and closed_circuit.closed

    def test_an_outage_fails_the_call_and_counts_once_per_attempt(self, stats, closed_circuit):
        from core.settings import settings

        stats.answers = [(500, "")]
        with pytest.raises(ServerError, match="HTTP 500"):
            NBAApiExtractor().get_season_totals("2025-26")
        assert len(stats.urls) == patches.STATS_ATTEMPTS * settings.retry_max_attempts
        # 3 failed calls (12 bad responses) is still under the threshold of 5.
        assert closed_circuit.failure_count == settings.retry_max_attempts
        assert closed_circuit.closed

    def test_a_4xx_fails_at_once(self, stats, closed_circuit):
        stats.answers = [(400, "Season is required")]
        with pytest.raises(json.JSONDecodeError):
            NBAApiExtractor().get_player_index("2026-27")
        assert len(stats.urls) == 1
        assert closed_circuit.failure_count == 0

    def test_an_outage_of_slow_answers_is_bounded_by_the_budget(self, stats, closed_circuit):
        from core.settings import settings

        stats.answers = [(500, "")]
        stats.latency = 10.0
        with pytest.raises(ServerError, match="HTTP 500"):
            NBAApiExtractor().get_player_index("2026-27")
        # Two requests per attempt, not four: 3 x 20 s plus with_retry's 2 s + 4 s.
        assert len(stats.urls) == 2 * settings.retry_max_attempts
        assert stats.elapsed == 3 * patches.STATS_BUDGET + 6



class TestRedirects:
    """An answer that sends the reader to an inside address is not followed (CVE-2026-33752), on the real curl_cffi and
    a server of this machine. The first address may be an inside one, or there would be nothing to try it on."""

    @pytest.fixture
    def server(self):
        """What it was asked for. It answers /fine and /secret, and sends every other reader on to /secret, on itself."""
        asked = []

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"          # its connections are kept

            def do_GET(self):
                path = self.path.split("?")[0]
                asked.append(path)
                self.send_response(200 if path in ("/fine", "/secret") else 302)
                self.send_header("Location", f"{self.server.sends_to}:{self.server.server_port}/secret")
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, format, *args): ...

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as httpd:
            threading.Thread(target=httpd.serve_forever, daemon=True).start()
            httpd.asked = asked
            httpd.address = f"http://127.0.0.1:{httpd.server_port}"
            yield httpd
            httpd.shutdown()
        patches.close_kept_sessions()

    # Over http wherever it leads (curl_cffi's own list of inside addresses lacks 0.0.0.0), over https by the address.
    @pytest.mark.parametrize(("sends_to", "refusal", "asks"), [
        ("http://127.0.0.1", patches.requests.exceptions.InvalidSchema, 1),
        ("http://0.0.0.0", patches.requests.exceptions.InvalidSchema, 1),
        ("https://127.0.0.1", patches.requests.exceptions.ConnectionError, 2),          # no answer, so asked again
    ])
    @pytest.mark.parametrize("kept", [True, False])
    def test_a_file_of_the_cdn(self, server, monkeypatch, kept, sends_to, refusal, asks):
        monkeypatch.setattr(patches.settings, "nba_cdn_keep_connections", kept)
        server.sends_to = sends_to
        read = partial(patches.get_cdn_file, proxy_url=None, headers={}, timeout=5)

        assert read(f"{server.address}/fine").status_code == 200          # a kept connection's later request is held to it too
        with pytest.raises(refusal, match="internal IP|in redirect"):
            read(f"{server.address}/plays.json")

        assert server.asked == ["/fine"] + ["/plays.json"] * asks

    @pytest.mark.parametrize("sends_to", ["http://0.0.0.0", "https://127.0.0.1"])
    def test_a_call_of_nba_api(self, server, monkeypatch, sends_to):
        monkeypatch.setattr(patches.settings, "nba_api_proxy_url", None)
        monkeypatch.setattr(NBAStatsHTTP, "base_url", server.address + "/{endpoint}")
        server.sends_to = sends_to

        with pytest.raises(patches.requests.exceptions.RequestException, match="internal IP|in redirect"):
            _send()

        assert server.asked == ["/playerindex"]


LOG_BODY = json.dumps({
    "resource": "playergamelogs",
    "parameters": {},
    "resultSets": [{
        "name": "PlayerGameLogs",
        "headers": ["PLAYER_ID", "GAME_ID", "GAME_DATE"],
        "rowSet": [[1626164, "0022600300", "2026-11-29T00:00:00"], [201599, "0022600300", "2026-11-29T00:00:00"]],
    }],
})


class TestASpanOfTheSeasonsLog:
    """`get_game_logs_between`: the nightly request over several nights, asked once (game_log_corrections.py)."""

    @pytest.fixture(autouse=True)
    def the_method_itself(self, monkeypatch, no_season_game_log):
        """Every other test gets an empty log in its place (tests/conftest.py)."""
        monkeypatch.setattr(NBAApiExtractor, "get_game_logs_between", no_season_game_log)

    @pytest.fixture
    def sent(self, stats, monkeypatch):
        """The keyword arguments of each request made."""
        requests, get = [], patches.requests.get
        monkeypatch.setattr(patches.requests, "get", lambda url, **kwargs: requests.append(kwargs) or get(url, **kwargs))
        return requests

    def test_it_asks_for_its_nights_of_the_season(self, stats, sent, closed_circuit):
        stats.answers = [(200, LOG_BODY)]

        frame = NBAApiExtractor().get_game_logs_between("2026-27", date(2026, 11, 26), date(2026, 12, 2))

        assert stats.urls == ["https://stats.nba.com/stats/playergamelogs"]
        (request,) = sent
        # Every other parameter goes out empty, as in the night's own request.
        assert {name: value for name, value in request["params"].items() if value != ""} == {
            "DateFrom": "11/26/2026", "DateTo": "12/02/2026", "Season": "2026-27",
        }
        assert request["timeout"] == 30
        assert list(frame["PLAYER_ID"]) == [1626164, 201599]

    def test_a_connection_that_breaks_is_the_callers_to_ask_again(self, stats, closed_circuit):
        """As on 2026-12-05. Not retried here, and not counted against the circuit the next pipelines share."""
        stats.broken = [patches.requests.exceptions.ConnectionError("curl: (56) BoringSSL SSL_read: BAD_DECRYPT")]

        with pytest.raises(patches.requests.exceptions.ConnectionError):
            NBAApiExtractor().get_game_logs_between("2026-27", date(2026, 11, 26), date(2026, 12, 2))

        assert len(stats.urls) == 1
        assert closed_circuit.failure_count == 0 and closed_circuit.closed
