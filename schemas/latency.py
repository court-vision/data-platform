"""
Latency page schemas: each backend route's response times and where they go.

The rows come from ops.request_timings, which the backend writes, one per
request (backend/services/request_timings.py). `parts` splits a request's
duration into buckets that add up to it ("espn", "postgres", "wait" for a
queue, "app" for the backend's own code, ...); here they are averaged per
request, so a route's parts add up to its mean.

`network` splits an outside HTTP call's bucket again into its phases on the
wire (backend core/http_phases.py): "connect" (DNS and TCP) and "tls" for a
call that opened a new connection, "send", "reply" (the wait for the first
byte: a round trip plus the other side's own time), "receive", and "shared"
for a read that joined an identical one in flight, and "other" for the rest of
the call (the HTTP client's own time, a retry's pause), so a bucket's phases
add up to its part. They are averaged over `network_requests`, the requests
that recorded them: rows from before the backend's migration 0064 have none.

Time on our own network (backend migration 0065): `wire` is the part of each of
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

    method: str
    route: str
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


class LatencyOverview(ApiModel):
    service: str
    window: LatencyWindow
    since: datetime
    until: datetime
    available: bool = Field(description="False until the backend's migration has created ops.request_timings")
    totals: LatencyStats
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
    bin_seconds: int
    route: Optional[RouteLatency] = Field(description="None when the route had no requests in the window")
    series: list[LatencyBin]
    slowest: list[SlowRequest] = Field(description="The slowest requests in the window, slowest first")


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


# ------------------------------- the Rust shadow ------------------------------- #
#
# Rows from ops.optimizer_shadows, which the backend writes one per comparison
# (backend/services/optimizer_shadows.py): each time Python answers the stream
# planner, the streaming line or the trade finder, the Rust service on features
# is asked the same question on the side and the two answers compared.


class ShadowTimes(ApiModel):
    """One side's times over the window's comparisons. None with no comparisons."""

    p50_ms: Optional[float] = None
    p95_ms: Optional[float] = None
    mean_ms: Optional[float] = None


class ShadowEndpoint(ApiModel):
    """One question the shadow asks (stream_plan, stream_line, trades_find) over the window."""

    endpoint: str
    runs: int = Field(description="Every row: comparisons, failures and skips")
    same: int = 0
    tie: int = Field(default=0, description="Other holders, equal on every level the planner ranks plans by")
    mismatch: int = 0
    failed: int = Field(default=0, description="The Rust call failed (down, slow or refusing)")
    skipped: int = Field(default=0, description="Not asked: the shadow's queue was full")
    compared: int = Field(default=0, description="same + tie + mismatch: the rows with both sides' times")
    python: ShadowTimes = Field(description="Python's time, over the compared rows")
    rust: ShadowTimes = Field(description="Rust's time as the api saw it (its round trip), over the compared rows")
    service: ShadowTimes = Field(description="The service's own time, where it reported one")
    speedup: Optional[float] = Field(default=None, description="Median of Python's time over Rust's, per comparison")
    answered: dict[str, int] = Field(default_factory=dict, description="Rows by the side whose answer the user got")
    last_at: Optional[datetime] = None


class ShadowIssue(ApiModel):
    """A comparison that came out different, or a Rust call that failed."""

    at: datetime
    endpoint: str
    outcome: str = Field(description="mismatch or failed")
    answered: str
    fields: list[str] = Field(description="What differed")
    python_ms: Optional[float] = None
    rust_ms: Optional[float] = None
    service_ms: Optional[float] = None
    error: Optional[str] = Field(default=None, description="A failure's exception type")
    context: dict[str, Any] = Field(description="The caller, league, team and window")
    detail: dict[str, Any] = Field(description="The rest of the log line: sizes, both answers' numbers, a message")
    version: Optional[str] = None


class ShadowOverview(ApiModel):
    window: LatencyWindow
    since: datetime
    until: datetime
    available: bool = Field(description="False until the backend's migration has created ops.optimizer_shadows")
    endpoints: list[ShadowEndpoint] = Field(description="stream_plan, stream_line and trades_find, then any other")
    issues: list[ShadowIssue] = Field(description="The newest mismatches and failures, newest first")


class ShadowResponse(ApiModel):
    """Response for GET /v1/dashboard/latency/shadow."""

    status: str
    message: str
    data: ShadowOverview
