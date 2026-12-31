"""
NBA API Patches

Replaces nba_api's ``NBAHTTP.send_api_request`` with a curl_cffi request that
impersonates Chrome (TLS fingerprint) and sends the Chrome-131 header set from
``sources.nba_cdn`` — the combination stats.nba.com and cdn.nba.com both accept.
``Host`` is derived from the request URL, so the one patch serves both hosts:

- ``nba_api.stats``  (NBAStatsHTTP → https://stats.nba.com/stats/...)
- ``nba_api.live``   (NBALiveHTTP  → https://cdn.nba.com/static/json/liveData/...)
  NBALiveHTTP subclasses NBAHTTP without overriding send_api_request, so the
  live scoreboard/boxscore calls inherit the patch automatically.

An optional residential proxy (``settings.nba_api_proxy_url``) is used when set;
cloud egress IPs are sometimes blocked by stats.nba.com.

stats.nba.com intermittently answers HTTP 500 with an empty body; the same
request usually succeeds when asked again. nba_api would hand that body to
``json.loads`` and raise a JSONDecodeError nothing retries, so for that host a
5xx, an empty body or a body that is not JSON is re-asked here a few times and,
if it stays bad, raised as a ``RetryableError`` (``ServerError`` for a 5xx,
``NetworkError`` otherwise) with the status code in the message — which is what
the extractors' ``@with_retry`` retries. The re-asks sit below
``nba_api_circuit``, so the circuit counts a call that stayed bad, not each
flaky response. 4xx is passed through untouched, and so is any answer from
cdn.nba.com: the live extractor reads an empty box score body as "no data yet".

The re-asks share one budget (``STATS_BUDGET``, requests and pauses together)
rather than a fresh timeout each, so answers that are slow as well as bad are
not multiplied by four: a call takes no longer than its first request or the
budget, whichever is longer. Each re-ask is logged (``stats_reask``), so a
night of flaky answers that all came good is still visible.

cdn.nba.com requests go over kept connections (``_kept_get``). The live-stats
pipeline reads the scoreboard and every box score of the night each 15 s, and
with a connection of its own every one of those requests opened a proxy tunnel
and a TLS session first (0.3-0.9 s a file on 2026-11-09, handshakes included).
nba_api's own ``send_api_request`` keeps one ``requests.Session``; this
replacement had dropped it. Only the connection is kept: each request still
goes out with the same headers and no cookies. ``NBA_CDN_KEEP_CONNECTIONS=false``
goes back to a connection per request.

A cdn.nba.com request that gets no answer is asked once more on a new
connection (``_cdn_get``), within the caller's own timeout. The proxy's entry
nodes go silent now and then. On the night of 2026-11-11 a kept tunnel through
such a node held its request for the whole 30 s five times (five failed runs,
each a minute without new stats), and a new connection whose first address did
not answer waited 15 s, the half of the timeout libcurl gives an address,
before it tried the next (the night's 15 s runs). So a connection gets a few
seconds to be made and the first ask a few more to be answered, not thirty.

This module must be imported early in application startup (see main.py) so the
patch is applied before any nba_api call is made.
"""

import threading
import time
from urllib.parse import urlsplit

from curl_cffi import CurlOpt, requests  # noqa: TID251 the NBA's client
from nba_api.library.http import NBAHTTP  # noqa: TID251 the NBA's client

from cv_core.logging import get_logger
from cv_core.resilience import NetworkError, ServerError
from core.settings import settings
from sources.nba_cdn import nba_cdn_headers

# The browser whose TLS and HTTP/2 a request is made to look like. curl_cffi knows newer ones too: this is the one both
# hosts are known to accept with the headers of `sources.nba_cdn`, so a change of it is tried against them first.
IMPERSONATE = "chrome124"
# A redirect is followed, but never to an inside address: loopback, a private network, a cloud's metadata. Without
# this curl_cffi follows it there, in every version (CVE-2026-33752: 0.15 only brought the word for it).
REDIRECTS = "safe"
# And only to https. The word goes by a list that lacks some inside addresses (0.0.0.0 is this machine too), but no
# service in here has a certificate for its address.
REDIRECTS_OVER = {CurlOpt.REDIR_PROTOCOLS_STR: b"https"}

STATS_HOST = "stats.nba.com"
# Requests per send_api_request call for a stats.nba.com response that is a
# 5xx or not JSON, and the pause before the first re-ask (doubles each time).
STATS_ATTEMPTS = 4
STATS_RETRY_DELAY = 1.0
# Seconds one send_api_request call may spend on a response that stays bad,
# requests and pauses together. A re-ask's timeout is what is left of it, and
# with less than STATS_MIN_TIMEOUT left after the pause no re-ask is made.
STATS_BUDGET = 20.0
STATS_MIN_TIMEOUT = 1.0

CDN_HOST = "cdn.nba.com"
# Seconds a cdn.nba.com connection gets to be made (name lookup, the proxy's
# tunnel and TLS; 0.3-0.9 s as a rule), and the seconds its first ask then gets
# to be answered. A live file answers in well under a second: on 2026-11-11 a
# whole night's box scores, read together, took 0.4 s at the median. libcurl
# tries the next of several addresses after 0.2 s, so an entry node that does
# not answer costs no more than that (with curl_cffi 0.7.4 it was half of this).
CDN_CONNECT_TIMEOUT = 4.0
CDN_ANSWER_TIMEOUT = 3.0
# With less than this left of the caller's timeout, no second ask is made.
CDN_MIN_TIMEOUT = 1.0
# What a cdn.nba.com request is asked again for: it got no answer (a timeout, a
# connection or a proxy tunnel that failed, a broken HTTP/2 stream, a body cut
# short). An answer, whatever its status, is the caller's to read.
CDN_REASK_ON = (
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
    requests.exceptions.ProxyError,
    requests.exceptions.HTTPError,
)
# Idle sessions kept per proxy. The live pipeline's box score readers
# (settings.live_box_score_workers) and a scoreboard read fit with room to
# spare; a session that comes back to a full shelf is closed.
CDN_KEPT = 16

# Sessions not in use, most recently used last, by the proxy they go through
# (a curl handle keeps the proxy it was last given). Each holds one curl handle
# and its open connection. A request takes one for itself, so a handle is never
# used by two threads at once, and takes the one used last, so a quiet night
# keeps reusing the same warm connections rather than cycling through cold ones.
_kept: dict[str | None, list] = {}
_kept_lock = threading.Lock()


def _shape(proxy_url: str | None) -> dict:
    """What every request here is sent with, whichever host it is for."""
    return {
        "impersonate": IMPERSONATE,
        "allow_redirects": REDIRECTS,
        "proxies": {"http": proxy_url, "https": proxy_url} if proxy_url else None,
    }


def _new_session():
    """A session with one curl handle of its own (not one per thread: `_kept_get` hands it to one request at a time)."""
    return requests.Session(use_thread_local_curl=False, curl_options=REDIRECTS_OVER)


def _single_get(url: str, **kwargs):
    """GET `url` on a connection of its own."""
    return requests.get(url, curl_options=REDIRECTS_OVER, **kwargs)


def _close(session) -> None:
    try:
        session.close()
    except Exception:
        pass


def _kept_get(url: str, proxy_url: str | None, fresh: bool = False, **kwargs):
    """GET `url` on a kept connection through `proxy_url`; the session goes back on the shelf when it answers.

    A request that raises closes its session, whatever state the connection was
    left in, and `fresh` asks on a new one, which is how the second ask is made
    (`_cdn_get`): the next session on the shelf may go through the same silent
    node. libcurl itself drops a kept connection the other end has closed, or
    one idle past its CURLOPT_MAXAGE_CONN (118 s), and connects again within the
    same request; what it cannot see is a connection whose other end has only
    stopped answering.
    """
    session = None
    if not fresh:
        with _kept_lock:
            idle = _kept.get(proxy_url)
            session = idle.pop() if idle else None
    if session is None:
        session = _new_session()
    try:
        response = session.get(url, **kwargs)
        # Only the connection is kept. A session would also send back whatever
        # cookies the last answer set; a request of its own never had any, and
        # each one here still goes out as that request did.
        session.cookies.clear()
    except BaseException:
        _close(session)
        raise
    with _kept_lock:
        idle = _kept.setdefault(proxy_url, [])
        if len(idle) < CDN_KEPT:
            idle.append(session)
            session = None
    if session is not None:
        _close(session)
    return response


def _cdn_timeout(total: float) -> tuple[float, float]:
    """curl_cffi's (connect, read) pair for a request that may take `total` seconds in all (it adds the two up)."""
    connect = min(CDN_CONNECT_TIMEOUT, total)
    return (connect, total - connect)


def _cdn_get(url: str, proxy_url: str | None, kept: bool, timeout: float, endpoint: str, **kwargs):
    """GET a cdn.nba.com file within `timeout` seconds, asking once more on a new connection if the first ask gets no answer.

    The first ask gets CDN_CONNECT_TIMEOUT + CDN_ANSWER_TIMEOUT seconds and the
    second what is left of `timeout`, so the call takes no longer than it did
    as one request. The second ask's failure is raised as it is.
    """

    def ask(seconds: float, fresh: bool):
        if kept:
            return _kept_get(url, proxy_url, fresh=fresh, timeout=_cdn_timeout(seconds), **kwargs)
        return _single_get(url, timeout=_cdn_timeout(seconds), **kwargs)

    started = time.monotonic()
    try:
        return ask(min(timeout, CDN_CONNECT_TIMEOUT + CDN_ANSWER_TIMEOUT), fresh=False)
    except CDN_REASK_ON as e:
        waited = time.monotonic() - started
        left = timeout - waited
        if left < CDN_MIN_TIMEOUT:
            raise
        get_logger("nba_api").warning(
            "cdn_reask",
            endpoint=endpoint,
            waited=round(waited, 3),
            error_type=type(e).__name__,
            error=str(e),
        )
    return ask(left, fresh=True)


def get_cdn_file(url: str, *, proxy_url: str | None, headers: dict[str, str], timeout: float):
    """GET a cdn.nba.com file without nba_api, asked for the way its own calls are here: the same browser
    shape, kept connections, and one more ask when nothing answers. `headers` go on top (If-None-Match
    and the like), and the answer comes back as it is, whatever its status."""
    return _cdn_get(
        url,
        proxy_url,
        kept=settings.nba_cdn_keep_connections,
        timeout=timeout,
        endpoint=urlsplit(url).path.rsplit("/", 1)[-1],
        headers={**nba_cdn_headers(CDN_HOST), **headers},
        **_shape(proxy_url),
    )


def close_kept_sessions() -> None:
    """Close every idle kept session (tests; a session in use closes itself if it fails)."""
    with _kept_lock:
        sessions = [session for idle in _kept.values() for session in idle]
        _kept.clear()
    for session in sessions:
        _close(session)


def _stats_failure(status_code: int, text: str, endpoint: str, valid_json: bool) -> Exception | None:
    """The retryable error for a stats.nba.com response, or None when it is usable (or a 4xx)."""
    if status_code >= 500:
        body = "an empty body" if not text.strip() else "a body"
        return ServerError(
            f"stats.nba.com returned HTTP {status_code} with {body} for {endpoint}",
            status_code=status_code,
        )
    if status_code >= 400 or valid_json:
        return None
    kind = "an empty body" if not text.strip() else "a non-JSON body"
    return NetworkError(f"stats.nba.com returned HTTP {status_code} with {kind} for {endpoint}")


def browser_impersonation_request(
    self,
    endpoint,
    parameters,
    referer=None,
    proxy=None,
    headers=None,
    timeout=None,
    raise_exception_on_error=False,
):
    """
    Replacement for NBAHTTP.send_api_request that uses curl_cffi
    with browser impersonation to avoid NBA API blocking.
    """
    base_url = self.base_url.format(endpoint=endpoint)

    # Library defaults first (they carry x-nba-stats-origin / x-nba-stats-token
    # for stats.nba.com), then the browser set wins for everything it names,
    # then per-call overrides.
    request_headers = dict(self.headers or {})
    request_headers.update(nba_cdn_headers(urlsplit(base_url).netloc))
    if headers:
        request_headers.update(headers)
    if referer:
        request_headers["Referer"] = referer

    # Clean 'None' values - standard requests drops None values automatically,
    # but curl_cffi sends them as the string "None". Filter them out.
    clean_params = {k: v for k, v in parameters.items() if v is not None}

    proxy_url = proxy or settings.nba_api_proxy_url

    host = urlsplit(base_url).netloc
    is_stats = host == STATS_HOST
    is_cdn = host == CDN_HOST
    attempts = STATS_ATTEMPTS if is_stats else 1

    request_timeout = timeout or 30
    started = time.monotonic()
    failure = None

    for attempt in range(1, attempts + 1):
        request = dict(params=clean_params, headers=request_headers, **_shape(proxy_url))
        try:
            if is_cdn:
                response = _cdn_get(
                    base_url,
                    proxy_url,
                    kept=settings.nba_cdn_keep_connections,
                    timeout=request_timeout,
                    endpoint=endpoint,
                    **request,
                )
            else:
                response = _single_get(base_url, timeout=request_timeout, **request)
        except requests.exceptions.Timeout as e:
            if failure is None:
                raise
            # A re-ask that ran out of time: report the answer that stayed bad.
            raise failure from e

        data = self.nba_response(
            response=response.text,
            status_code=response.status_code,
            url=base_url,
        )
        failure = (
            _stats_failure(response.status_code, response.text, endpoint, data.valid_json())
            if is_stats
            else None
        )
        if failure is None:
            break
        delay = STATS_RETRY_DELAY * 2 ** (attempt - 1)
        # What the next request would have left of the budget after the pause.
        left = STATS_BUDGET - (time.monotonic() - started) - delay
        if attempt == attempts or left < STATS_MIN_TIMEOUT:
            raise failure
        get_logger("nba_api").warning(
            "stats_reask",
            endpoint=endpoint,
            status_code=response.status_code,
            attempt=attempt,
            wait=delay,
            error=str(failure),
        )
        time.sleep(delay)  # noqa: TID251 before asking the NBA again
        request_timeout = min(timeout or 30, left)

    if raise_exception_on_error and not data.valid_json():
        raise Exception("InvalidResponse: Response is not in a valid JSON format.")
    return data


def apply_nba_api_patch():
    """Apply the browser impersonation patch to nba_api."""
    NBAHTTP.send_api_request = browser_impersonation_request


# Apply the patch immediately when this module is imported
apply_nba_api_patch()
