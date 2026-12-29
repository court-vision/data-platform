"""
Latency page schemas: each route's response times, in every service that measures
its own, and where the backend's go.

They come from our own metrics, one point of `api.request` per request, or
the daily totals of those where a window has too many of them (`by_day`; see
services/latency_service.py). The backend's say more than how long it took:
`parts` splits a request's duration into buckets that add up to it ("espn", "postgres", "wait" for a
queue, "app" for the backend's own code, ...); here they are averaged per
request, so a route's parts add up to its mean.

`network` splits an outside HTTP call's bucket again into its phases on the
wire (backend core/http_phases.py): "connect" (DNS and TCP) and "tls" for a
call that opened a new connection, "send", "reply" (the wait for the first
byte: a round trip plus the other side's own time), "receive", and "shared"
for a read that joined an identical one in flight, and "other" for the rest of
the call (the HTTP client's own time, a retry's pause), so a bucket's phases
add up to its part. They are averaged over `network_requests`, the requests
that recorded them.

Time on our own network: `wire` is the part of each of
our own pieces' bucket (postgres, redis, features, sqlmate, fantasy_writer)
that the data spent in transit, in the same units as `parts` and never more
than its bucket's part (Postgres and Redis estimated from a measured round
trip, our services from the time they report for their own work). `browser`
is the trip between the browser and the api, which only the browser sees:
"setup" (DNS, TCP and TLS of a new connection), "transit" (the request leaving
to the reply's last byte, less the api's own time) and "queued" (the browser's
own wait before sending, a CORS preflight included), averaged over
`browser_requests`, the requests a page sent its timing back for.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal, Optional

from pydantic import Field

from schemas.common import ApiModel

LatencyWindow = Literal["1h", "24h", "7d", "30d"]


class LatencyStats(ApiModel):
    """Response times over a set of requests. Percentiles are None with no requests."""

    requests: int = 0
    errors: int = Field(default=0, description="Requests answered with a 5xx")
    p50_ms: Optional[float] = None
    p95_ms: Optional[float] = None
    p99_ms: Optional[float] = None
    mean_ms: Optional[float] = None
    max_ms: Optional[float] = None


class RouteLatency(LatencyStats):
    """One route (method + path template) over the window."""

    service: str
    method: str
    route: str
    people: int = Field(default=0, description="How many different people asked, where the service knows who does")
    parts: dict[str, float] = Field(default_factory=dict, description="Mean ms per request, by bucket; sums to mean_ms")
    calls: dict[str, float] = Field(default_factory=dict, description="Mean calls per request, by bucket")
    network_requests: int = Field(
        default=0, description="Requests that recorded their phases on the wire: what network and new_connections average over"
    )
    network: dict[str, dict[str, float]] = Field(
        default_factory=dict,
        description="Mean ms per request, by bucket then phase on the wire; a bucket's phases add up to its part",
    )
    new_connections: dict[str, float] = Field(
        default_factory=dict, description="Mean connections opened per request, by bucket (not rounded: a busy route opens few)"
    )
    open_ms: dict[str, float] = Field(
        default_factory=dict,
        description="What opening one connection cost, by bucket: its Connect and TLS time over the connections it "
        "opened, from the window's totals",
    )
    wire: dict[str, float] = Field(
        default_factory=dict,
        description="Mean ms per request on our own network, by bucket: a share of that bucket's part, never added to it",
    )
    wire_requests: int = Field(default=0, description="Requests that recorded their time on our own network")
    browser: dict[str, float] = Field(
        default_factory=dict,
        description="The trip between the browser and the api, ms per request: setup, transit, queued",
    )
    browser_requests: int = Field(default=0, description="Requests a page sent its own timing back for")


class ServiceLatency(LatencyStats):
    """All of one service's requests over the window."""

    service: str


class TimedMetric(ApiModel):
    """Something else that a service times: a call to another, a job, a model's answer."""

    service: str
    name: str
    about: str
    points: int
    failed: int
    p50_ms: Optional[float]
    p95_ms: Optional[float]
    max_ms: Optional[float]


class LatencyOverview(ApiModel):
    service: str = Field(description="Whose requests these are: a service's, or `all` of theirs")
    services: list[str] = Field(description="Every service that measures its requests")
    window: LatencyWindow
    since: datetime
    until: datetime
    available: bool = Field(description="False until the backend's migration has created the metrics tables")
    by_day: bool = Field(
        default=False,
        description="The numbers are the daily totals': percentiles within 5%, and not who asked or where the time went",
    )
    totals: LatencyStats
    by_service: list[ServiceLatency] = Field(default_factory=list, description="Of all services: each one, the busiest first")
    timed: list[TimedMetric] = Field(default_factory=list, description="What else they time, in ms, the slowest first")
    routes: list[RouteLatency] = Field(description="Most total time first (requests × mean)")


class LatencyBin(ApiModel):
    """One slice of the window. Empty slices are included, with no percentiles."""

    at: datetime = Field(description="Start of the slice")
    requests: int = 0
    errors: int = 0
    p50_ms: Optional[float] = None
    p95_ms: Optional[float] = None
    parts: dict[str, float] = Field(default_factory=dict, description="Mean ms per request, by bucket")
    wire: dict[str, float] = Field(default_factory=dict, description="Mean ms per request on our own network, by bucket")
    browser: dict[str, float] = Field(
        default_factory=dict, description="The trip between the browser and the api, ms per request that sent one"
    )


class SlowRequest(ApiModel):
    started_at: datetime
    duration_ms: float
    status_code: int
    parts: dict[str, float]
    calls: dict[str, int]
    network: dict[str, dict[str, float]] = Field(default_factory=dict, description="ms by bucket then phase")
    new_connections: dict[str, int] = Field(default_factory=dict, description="Connections opened, by bucket")
    wire: dict[str, float] = Field(default_factory=dict, description="ms on our own network, by bucket")
    browser: dict[str, float] = Field(
        default_factory=dict, description="The trip between the browser and the api, when the page sent it"
    )
    trace_id: Optional[str] = Field(default=None, description="Set when the request's trace went to Railway")
    version: Optional[str] = None


class RouteLatencyDetail(ApiModel):
    service: str
    window: LatencyWindow
    since: datetime
    until: datetime
    available: bool
    by_day: bool = Field(
        default=False,
        description="It had too many requests to read them, so the numbers are the daily totals': percentiles within 5%, and not who asked or where the time went",
    )
    trips_left_out: bool = Field(
        default=False, description="Browsers sent too many timings in the window to look for this route's, so no `browser` here has any"
    )
    bin_seconds: int
    route: Optional[RouteLatency] = Field(description="None when the route had no requests in the window")
    series: list[LatencyBin]
    slowest: list[SlowRequest] = Field(description="The slowest requests in the window, slowest first; none by day")


class LatencyResponse(ApiModel):
    """Response for GET /v1/dashboard/latency."""

    status: str
    message: str
    data: LatencyOverview


class RouteLatencyResponse(ApiModel):
    """Response for GET /v1/dashboard/latency/route."""

    status: str
    message: str
    data: RouteLatencyDetail


# ----------------------------- questions to features ----------------------------- #


class QuestionTimes(ApiModel):
    """Over the answers of the window. None with no answer."""

    p50_ms: Optional[float] = None
    p95_ms: Optional[float] = None


class Question(ApiModel):
    """One question that the backend asks the features service (stream_plan, day_plan, ...), over the window."""

    question: str
    answered: int
    failed: int = Field(description="Asked, and got no answer that could be used")
    not_asked: int = Field(description="Not asked, because the service had just been too slow")
    trip: QuestionTimes = Field(description="As the backend saw it, the way there and back included")
    service: QuestionTimes = Field(description="The service's own time, where it says it")
    last_at: datetime


class FailedQuestion(ApiModel):
    at: datetime
    question: str
    why: str = Field(description="The status it answered with, or the kind of error")
    ms: Optional[float] = Field(description="How long the backend waited")
    detail: dict[str, Any] = Field(description="What it was asked for: the caller, a league, a team, sizes")


class QuestionsOverview(ApiModel):
    window: LatencyWindow
    since: datetime
    until: datetime
    available: bool = Field(description="False until the backend's migration has created the metrics tables")
    questions: list[Question] = Field(description="The one asked most first")
    failures: list[FailedQuestion] = Field(description="The newest first")


class QuestionsResponse(ApiModel):
    """Response for GET /v1/dashboard/latency/questions."""

    status: str
    message: str
    data: QuestionsOverview
