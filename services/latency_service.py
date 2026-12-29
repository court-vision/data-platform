"""
The Latency page's numbers, read from our own metrics (ops.metric_points, which the metrics proxy writes: the repo moxie).

Every service sends one `api.request` for each request it answers: its route, status and time. The backend's also say
where the time went (backend/services/request_metrics.py): `parts`, the total split into buckets that add up to it, and
who asked. A page is of one service, or of all of them at once. Percentiles are computed by Postgres; a route's parts are
averaged per request, so they add up to its mean. Each page's queries share one REPEATABLE READ snapshot, so points that
arrive meanwhile can't land in one aggregate and miss the next.

`network` ("espn.reply": ms) and `new_connections` are averaged over the requests that recorded them, and the network
keys are nested by bucket. `wire`, the time on our own network, is returned in the units of `parts`: each bucket's mean
part is scaled by the share of that part the requests that recorded `wire` spent on our own network. The trip between the
browser and the api comes from the points of `browser.trip`, joined by the request's key, and is averaged over the
requests a page sent a timing for. A service that records only how long it took has none of these.

Every request is a point of its own: `api.request` has a rule, and the proxy never asks for a share of a metric that has
one, so nothing here looks at how many a point stands for.

A week or a month is far too many points to read (services/metric_reads.py), so those windows are whole days, today's included,
and their numbers are the daily totals' (ops.metric_days): how many, how many failed, and percentiles that are within 5%. The
totals don't know who asked or where the time went. A route that had few enough requests is still read point by point, without
the browser's trips when there are too many of those to look through.
Blocking: call these through `run_in_db_thread`.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta, timezone
from typing import Any, Optional

from db.base import db
from schemas.latency import (
    LatencyBin,
    LatencyOverview,
    LatencyStats,
    LatencyWindow,
    RouteLatency,
    RouteLatencyDetail,
    ServiceLatency,
    SlowRequest,
    TimedMetric,
)
from services.metric_reads import READ_AT_MOST, snapshot
from services.metrics_service import percentile

# Each window and the width of one slice of its time series.
WINDOWS: dict[str, tuple[timedelta, int]] = {
    "1h": (timedelta(hours=1), 300),
    "24h": (timedelta(hours=24), 3600),
    "7d": (timedelta(days=7), 6 * 3600),
    "30d": (timedelta(days=30), 86400),
}
BY_DAY: frozenset[str] = frozenset({"7d", "30d"})
A_DAY = 86400
SLOWEST = 20
ALL = "all"             # every service at once

# The requests of a window, one row each, and the browser's trips; `subject` narrows the requests to one route. The day picks the
# table's partitions.
_REQUESTS = """
WITH request AS (
    SELECT at, service, service || ' ' || subject AS route, outcome, value AS ms, labels->>'status' AS status,
           labels->>'user' AS person, detail->>'key' AS key,
           detail->'parts' AS parts, detail->'calls' AS calls, detail->'network' AS network,
           detail->'new_connections' AS new_connections, detail->'wire' AS wire,
           detail->>'trace_id' AS trace_id, detail->>'version' AS version
    FROM ops.metric_points
    WHERE metric = 'api.request' AND service = ANY(%(services)s)
        AND day >= (%(since)s AT TIME ZONE 'UTC')::date AND at >= %(since)s AND at < %(until)s {only}
), trip AS ({trips})
"""
_ONLY_ROUTE = "AND subject = %(subject)s"

# A page sends its timing after the answer, so it has no end here. One sent again after midnight (UTC) is kept a second time.
_TRIPS = """
SELECT DISTINCT ON (detail->>'key') detail->>'key' AS key, (detail->>'setup')::double precision AS setup, value AS transit,
       (detail->>'queued')::double precision AS queued
FROM ops.metric_points
WHERE metric = 'browser.trip' AND service = ANY(%(services)s)
    AND day >= (%(since)s AT TIME ZONE 'UTC')::date AND at >= %(since)s
ORDER BY detail->>'key', at
"""
_NO_TRIPS = "SELECT ''::text AS key, 0::double precision AS setup, 0::double precision AS transit, 0::double precision AS queued WHERE false"

_STATS = """
    count(*) AS requests,
    count(*) FILTER (WHERE outcome = 'failed') AS errors,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) AS p50,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) AS p95,
    percentile_cont(0.99) WITHIN GROUP (ORDER BY ms) AS p99,
    avg(ms) AS mean,
    max(ms) AS max
"""

# What the requests are grouped by: a route each, or a slice of the window.
_BY_ROUTE = "route"
_BY_SLICE = "floor(extract(epoch FROM at) / %(bin)s)::bigint"

# Every route, every service (its `route` is null) and all of them (its `service` too), in one read of the requests.
# `count(network)` and `count(wire)`: the requests that recorded their phases, and their time on our own network.
_ROUTES_SQL = f"""
SELECT service, route, {_STATS}, count(network), count(wire), count(DISTINCT person)
FROM request
GROUP BY GROUPING SETS ((service, route), (service), ())
"""

_SERIES_SQL = f"""
SELECT {_BY_SLICE},
    count(*),
    count(*) FILTER (WHERE outcome = 'failed'),
    percentile_cont(0.5) WITHIN GROUP (ORDER BY ms),
    percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)
FROM request
GROUP BY 1
"""

# Every map of the requests at once, each key added up. `wired_parts` are the parts of the requests that recorded `wire`.
# Only the backend's have any, and the others are most of a month's.
_SUMS_SQL = """
SELECT {by}, map.name, entry.key, sum(entry.value::double precision)
FROM (SELECT * FROM request WHERE coalesce(parts, calls, network, new_connections, wire) IS NOT NULL) AS split
CROSS JOIN LATERAL (VALUES
    ('parts', parts), ('calls', calls), ('network', network), ('new_connections', new_connections), ('wire', wire),
    ('wired_parts', CASE WHEN wire IS NOT NULL THEN parts END)
) AS map (name, entries)
CROSS JOIN LATERAL jsonb_each_text(map.entries) AS entry
GROUP BY 1, 2, 3
"""

_TRIP_SUMS_SQL = """
SELECT {by}, count(*), sum(setup), sum(transit), sum(queued)
FROM request JOIN trip USING (key)
GROUP BY 1
"""

_SLOWEST_SQL = """
SELECT at, ms, status, parts, calls, network, new_connections, wire, trace_id, version, setup, transit, queued
FROM (SELECT * FROM request ORDER BY ms DESC, at DESC LIMIT %(slowest)s) AS slow
LEFT JOIN trip USING (key)
ORDER BY ms DESC, at DESC
"""

# What else is timed: a call to another service, a job, a model's answer. One that never came back says no time, and counts.
_TIMED_SQL = """
SELECT p.service, p.metric, m.about, sum(p.stands_for), sum(p.stands_for) FILTER (WHERE p.outcome = 'failed'),
       percentile_cont(ARRAY[0.5, 0.95]) WITHIN GROUP (ORDER BY p.value), max(p.value)
FROM ops.metric_points p JOIN ops.metrics m ON m.service = p.service AND m.name = p.metric
WHERE m.unit = 'ms' AND m.name <> 'api.request' AND m.gone_at IS NULL
    AND (%(service)s::text IS NULL OR p.service = %(service)s::text)
    AND p.day >= (%(since)s AT TIME ZONE 'UTC')::date AND p.at >= %(since)s AND p.at < %(until)s
GROUP BY p.service, p.metric, m.about
"""

# The daily totals of every route, or of one, and of whatever else is timed.
_TOTALS = "points, failed, \"values\", total, longest, buckets"
_ROUTE_DAYS_SQL = f"""
SELECT service, subject, day, {_TOTALS} FROM ops.metric_days
WHERE metric = 'api.request' AND service = ANY(%(services)s) AND day >= (%(since)s AT TIME ZONE 'UTC')::date
    AND day <= (%(until)s AT TIME ZONE 'UTC')::date {{only}}
"""
_HOW_MANY_SQL = """
SELECT coalesce(sum(points), 0) FROM ops.metric_days
WHERE service = %(service)s AND metric = %(metric)s AND day >= (%(since)s AT TIME ZONE 'UTC')::date
"""
_TIMED_DAYS_SQL = f"""
SELECT d.service, d.metric, m.about, {_TOTALS}
FROM ops.metric_days d JOIN ops.metrics m ON m.service = d.service AND m.name = d.metric
WHERE m.unit = 'ms' AND m.name <> 'api.request' AND m.gone_at IS NULL
    AND (%(service)s::text IS NULL OR d.service = %(service)s::text)
    AND d.day >= (%(since)s AT TIME ZONE 'UTC')::date AND d.day <= (%(until)s AT TIME ZONE 'UTC')::date
"""

_SERVICES_SQL = "SELECT service FROM ops.metrics WHERE name = 'api.request' AND gone_at IS NULL ORDER BY service"


def window_bounds(window: LatencyWindow, now: Optional[datetime] = None) -> tuple[datetime, datetime]:
    """The window as [since, until): every query counts requests from `since` up to, not including, `until`. One of days
    starts with the first of them (in UTC, as the totals count them)."""
    until = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    since = until - WINDOWS[window][0]
    if window in BY_DAY:
        since = datetime.combine(since.date() + timedelta(days=1), time.min, timezone.utc)
    return since, until


def available() -> bool:
    row = db.execute_sql("SELECT to_regclass('ops.metric_points')").fetchone()
    return row is not None and row[0] is not None


def on_wire(parts: dict[str, float], wire: dict[str, float], wired_parts: dict[str, float]) -> dict[str, float]:
    """Each bucket's mean time on our own network, in the units of `parts` (its mean part): the part
    times the share of it that the requests which recorded `wire` spent on the wire (sums over them)."""
    out = {}
    for bucket, total in wire.items():
        base, part = wired_parts.get(bucket, 0.0), parts.get(bucket, 0.0)
        if total > 0 and base > 0 and part > 0:
            ms = round(part * min(1.0, total / base), 1)
            if ms > 0:
                out[bucket] = ms
    return out


def browser_trip(requests: int, setup: float, transit: float, queued: float) -> dict[str, float]:
    """The browser's sums over `requests` requests -> the mean trip per request."""
    if requests <= 0:
        return {}
    return {"setup": round(setup / requests, 1), "transit": round(transit / requests, 1),
            "queued": round(queued / requests, 1)}


def nest(flat: dict[str, float]) -> dict[str, dict[str, float]]:
    """{"espn.reply": 140.2} -> {"espn": {"reply": 140.2}}; a key with no phase is left out."""
    nested: dict[str, dict[str, float]] = {}
    for key, value in flat.items():
        bucket, dot, phase = key.partition(".")
        if dot and bucket and phase:
            nested.setdefault(bucket, {})[phase] = value
    return nested


def _ms(value) -> Optional[float]:
    return None if value is None else round(float(value), 1)


def stats(row: Iterable) -> LatencyStats:
    """A LatencyStats from the `_STATS` columns, in their order."""
    requests, errors, p50, p95, p99, mean, max_ = row
    return LatencyStats(
        requests=int(requests or 0), errors=int(errors or 0),
        p50_ms=_ms(p50), p95_ms=_ms(p95), p99_ms=_ms(p99), mean_ms=_ms(mean), max_ms=_ms(max_),
    )


def per_request(sums: dict[str, float], requests: int, digits: int = 1) -> dict[str, float]:
    """Bucket sums over `requests` requests -> the mean per request (a request without the bucket counts as 0)."""
    if requests <= 0:
        return {}
    return {key: round(total / requests, digits) for key, total in sums.items() if total > 0}


def opening(network: dict[str, float], opened: dict[str, float]) -> dict[str, float]:
    """What opening one connection cost each bucket: its Connect and TLS time over the connections it
    opened, from the window's totals. A mean of the rounded per-request means would lose it on a busy
    route, which opens a connection in thousands of requests."""
    cost = {}
    for bucket, count in opened.items():
        if count > 0:
            ms = network.get(f"{bucket}.connect", 0.0) + network.get(f"{bucket}.tls", 0.0)
            cost[bucket] = round(ms / count, 1)
    return cost


def total_time(route: RouteLatency) -> float:
    """What the page orders routes by: the time they cost the service in the window."""
    return route.requests * (route.mean_ms or 0.0)


type _Sums = dict[str, dict[str, float]]        # {"parts": {"espn": ms}, "calls": ...}
type _Trip = tuple[int, float, float, float]    # the requests a page timed, and their setup, transit and queued ms


class _Asked:
    """The requests of one page, and the questions asked of them."""

    def __init__(self, services: list[str], since: datetime, until: datetime, subject: Optional[str] = None, bin_seconds: int = 1,
                 with_trips: bool = True):
        self._requests = _REQUESTS.format(only=_ONLY_ROUTE if subject else "", trips=_TRIPS if with_trips else _NO_TRIPS)
        self._params: dict[str, Any] = {
            "services": services, "since": since, "until": until, "subject": subject, "bin": bin_seconds, "slowest": SLOWEST}

    def rows(self, sql: str):
        return db.execute_sql(self._requests + sql, self._params)

    def sums(self, by: str) -> dict[Any, _Sums]:
        """By route or slice, added up over its requests."""
        found: dict[Any, _Sums] = {}
        for group, name, key, total in self.rows(_SUMS_SQL.format(by=by)):
            found.setdefault(group, {}).setdefault(name, {})[key] = float(total or 0)
        return found

    def trips(self, by: str) -> dict[Any, _Trip]:
        return {group: (int(n), float(setup or 0), float(transit or 0), float(queued or 0))
                for group, n, setup, transit, queued in self.rows(_TRIP_SUMS_SQL.format(by=by))}


_NO_TRIP: _Trip = (0, 0.0, 0.0, 0.0)


def _added(slices: Iterable[_Sums]) -> _Sums:
    """A route's sums from those of its slices."""
    total: _Sums = {}
    for of in slices:
        for name, entries in of.items():
            into = total.setdefault(name, {})
            for key, value in entries.items():
                into[key] = into.get(key, 0.0) + value
    return total


@dataclass
class _Counted:
    """The numbers of every request, of each service's, and of each route's."""

    totals: LatencyStats
    by_service: list[ServiceLatency]    # the busiest first
    routes: list[RouteLatency]          # the costliest first


def _busiest_first(by_service: list[ServiceLatency]) -> list[ServiceLatency]:
    return sorted(by_service, key=lambda s: (-s.requests, s.service))


def _costliest_first(routes: list[RouteLatency]) -> list[RouteLatency]:
    return sorted(routes, key=lambda r: (-total_time(r), r.route, r.method, r.service))


def _counted(asked: _Asked, sums: dict[Any, _Sums], trips: dict[Any, _Trip]) -> _Counted:
    totals, by_service, routes = LatencyStats(), [], []
    for service, key, *columns, timed, wired, people in asked.rows(_ROUTES_SQL):
        base = stats(columns)
        if service is None:
            totals = base
            continue
        if key is None:
            by_service.append(ServiceLatency(service=service, **base.model_dump()))
            continue
        of = sums.get(key, {})
        parts = per_request(of.get("parts", {}), base.requests)
        network, opened = of.get("network", {}), of.get("new_connections", {})
        trip = trips.get(key, _NO_TRIP)
        method, _, route = key.removeprefix(f"{service} ").partition(" ")
        routes.append(RouteLatency(
            **base.model_dump(), service=service, method=method, route=route, people=int(people),
            parts=parts,
            calls=per_request(of.get("calls", {}), base.requests, digits=2),
            network_requests=int(timed),
            network=nest(per_request(network, timed)),
            # Not rounded: a busy route opens one connection in thousands, or millions, of requests.
            new_connections={b: n / timed for b, n in opened.items() if n > 0 and timed > 0},
            open_ms=opening(network, opened),
            wire=on_wire(parts, of.get("wire", {}), of.get("wired_parts", {})),
            wire_requests=int(wired),
            browser=browser_trip(*trip),
            browser_requests=trip[0],
        ))
    return _Counted(totals, _busiest_first(by_service), _costliest_first(routes))


@dataclass
class _Totals:
    """Daily totals, added up."""

    points: int = 0
    failed: int = 0
    timed: int = 0          # how many of the points said how long they took
    ms: float = 0.0
    longest: Optional[float] = None
    buckets: Counter[str] = field(default_factory=Counter)

    def add(self, points: int, failed: int, timed: int, ms: float, longest: Optional[float], buckets: Mapping[str, int]) -> None:
        self.points += points
        self.failed += failed
        self.timed += timed
        self.ms += ms
        if longest is not None:
            self.longest = longest if self.longest is None else max(self.longest, longest)
        self.buckets.update(buckets)

    def percentile(self, share: float) -> Optional[float]:
        """The middle of the bucket it falls in, which can be past the longest of them."""
        value = percentile(self.buckets, share)
        return value if value is None or self.longest is None else min(value, self.longest)

    def stats(self) -> LatencyStats:
        mean = self.ms / self.timed if self.timed else None
        return stats((self.points, self.failed, *map(self.percentile, (0.5, 0.95, 0.99)), mean, self.longest))


def _route_days(services: list[str], bounds: tuple[datetime, datetime], subject: Optional[str] = None) -> list[tuple]:
    since, until = bounds
    return db.execute_sql(_ROUTE_DAYS_SQL.format(only=_ONLY_ROUTE if subject else ""),
                          {"services": services, "since": since, "until": until, "subject": subject}).fetchall()


def _named(service: str, subject: str, base: LatencyStats) -> RouteLatency:
    method, _, route = subject.partition(" ")
    return RouteLatency(**base.model_dump(), service=service, method=method, route=route)


def _counted_by_day(services: list[str], bounds: tuple[datetime, datetime]) -> _Counted:
    totals = _Totals()
    by_service: dict[str, _Totals] = {}
    by_route: dict[tuple[str, str], _Totals] = {}
    for service, subject, _, *day in _route_days(services, bounds):
        for of in (totals, by_service.setdefault(service, _Totals()), by_route.setdefault((service, subject), _Totals())):
            of.add(*day)
    return _Counted(
        totals.stats(),
        _busiest_first([ServiceLatency(service=service, **of.stats().model_dump()) for service, of in by_service.items()]),
        _costliest_first([_named(service, subject, of.stats()) for (service, subject), of in by_route.items()]))


def services() -> list[str]:
    """Every service that says how long its requests take."""
    return [name for (name,) in db.execute_sql(_SERVICES_SQL)]


def _timed(bounds: tuple[datetime, datetime], service: str, by_day: bool) -> list[TimedMetric]:
    since, until = bounds
    params = {"service": None if service == ALL else service, "since": since, "until": until}
    found = []
    if by_day:
        every: dict[tuple[str, str, str], _Totals] = {}
        for of, name, about, *day in db.execute_sql(_TIMED_DAYS_SQL, params):
            every.setdefault((of, name, about), _Totals()).add(*day)
        for (of, name, about), totals in every.items():
            found.append(TimedMetric(service=of, name=name, about=about, points=totals.points, failed=totals.failed,
                                     p50_ms=_ms(totals.percentile(0.5)), p95_ms=_ms(totals.percentile(0.95)), max_ms=_ms(totals.longest)))
    else:
        for of, name, about, points, failed, middle, longest in db.execute_sql(_TIMED_SQL, params):
            p50, p95 = middle or (None, None)
            found.append(TimedMetric(service=of, name=name, about=about, points=int(points), failed=int(failed or 0),
                                     p50_ms=_ms(p50), p95_ms=_ms(p95), max_ms=_ms(longest)))
    return sorted(found, key=lambda one: (-(one.p95_ms or 0), one.service, one.name))


def build_overview(window: LatencyWindow, service: str = ALL, now: Optional[datetime] = None) -> LatencyOverview:
    since, until = window_bounds(window, now)
    by_day = window in BY_DAY
    if not available():
        return LatencyOverview(service=service, services=[], window=window, since=since, until=until, available=False,
                               totals=LatencyStats(), routes=[])
    with snapshot():
        known = services()
        whose = known if service == ALL else [service]
        if by_day:
            counted = _counted_by_day(whose, (since, until))
        else:
            asked = _Asked(whose, since, until)
            counted = _counted(asked, asked.sums(_BY_ROUTE), asked.trips(_BY_ROUTE))
        timed = _timed((since, until), service, by_day)
    return LatencyOverview(service=service, services=known, window=window, since=since, until=until, available=True, by_day=by_day,
                           totals=counted.totals, by_service=counted.by_service if service == ALL else [], timed=timed,
                           routes=counted.routes)


def fill_series(
    since: datetime,
    until: datetime,
    bin_seconds: int,
    rows: dict[int, tuple],
    parts: dict[int, dict[str, float]],
) -> list[LatencyBin]:
    """Every slice from `since` to `until`, the empty ones included, oldest first.

    `rows` maps a slice number (epoch seconds // bin_seconds) to its
    (requests, errors, p50, p95); `parts` to its bucket sums.
    """
    first = int(since.timestamp()) // bin_seconds
    last = int(until.timestamp()) // bin_seconds
    series = []
    for slice_ in range(first, last + 1):
        requests, errors, p50, p95 = rows.get(slice_, (0, 0, None, None))
        series.append(LatencyBin(
            at=datetime.fromtimestamp(slice_ * bin_seconds, tz=timezone.utc),
            requests=int(requests), errors=int(errors), p50_ms=_ms(p50), p95_ms=_ms(p95),
            parts=per_request(parts.get(slice_, {}), int(requests)),
        ))
    return series


def _route_by_day(service: str, subject: str, window: LatencyWindow, bounds: tuple[datetime, datetime],
                  days: list[tuple]) -> RouteLatencyDetail:
    """A route that had too many requests to read: how many and how long, a slice a day."""
    since, until = bounds
    totals = _Totals()
    slices = {}
    for _, _, day, *one in days:
        of = _Totals()
        of.add(*one)
        totals.add(*one)
        slices[int(datetime.combine(day, time.min, timezone.utc).timestamp()) // A_DAY] = (
            of.points, of.failed, of.percentile(0.5), of.percentile(0.95))
    return RouteLatencyDetail(
        service=service, window=window, since=since, until=until, available=True, by_day=True, bin_seconds=A_DAY,
        route=_named(service, subject, totals.stats()), series=fill_series(since, until, A_DAY, slices, {}), slowest=[])


def build_route(
    method: str,
    route: str,
    window: LatencyWindow,
    service: str,
    now: Optional[datetime] = None,
) -> RouteLatencyDetail:
    since, until = window_bounds(window, now)
    bin_seconds = WINDOWS[window][1]
    if not available():
        return RouteLatencyDetail(service=service, window=window, since=since, until=until, available=False,
                                  bin_seconds=bin_seconds, route=None, series=[], slowest=[])

    subject = f"{method} {route}"
    key = f"{service} {subject}"
    with_trips = True
    with snapshot():
        if window in BY_DAY:
            days = _route_days([service], (since, until), subject)
            if sum(points for _, _, _, points, *_ in days) > READ_AT_MOST:
                return _route_by_day(service, subject, window, (since, until), days)
            [trips_in_all] = db.execute_sql(_HOW_MANY_SQL, {"service": service, "metric": "browser.trip", "since": since}).fetchone()
            with_trips = trips_in_all <= READ_AT_MOST
        asked = _Asked([service], since, until, subject, bin_seconds, with_trips)
        sums, trips = asked.sums(_BY_SLICE), asked.trips(_BY_SLICE)
        timed, setup, transit, queued = (sum(column) for column in zip(_NO_TRIP, *trips.values()))
        found = _counted(asked, {key: _added(sums.values())}, {key: (int(timed), setup, transit, queued)}).routes
        rows = {int(slice_): tuple(rest) for slice_, *rest in asked.rows(_SERIES_SQL)}
        slowest = [
            SlowRequest(started_at=at, duration_ms=round(ms, 1), status_code=int(status), parts=parts or {}, calls=calls or {},
                        network=nest(network or {}), new_connections=opened or {}, wire=wire or {},
                        browser={} if transit is None else {"setup": setup, "transit": transit, "queued": queued},
                        trace_id=trace_id, version=version)
            for at, ms, status, parts, calls, network, opened, wire, trace_id, version, setup, transit, queued
            in asked.rows(_SLOWEST_SQL)
        ]
    series = fill_series(since, until, bin_seconds, rows, {slice_: of.get("parts", {}) for slice_, of in sums.items()})
    for slice_bin in series:
        slice_ = int(slice_bin.at.timestamp()) // bin_seconds
        of = sums.get(slice_, {})
        slice_bin.wire = on_wire(slice_bin.parts, of.get("wire", {}), of.get("wired_parts", {}))
        slice_bin.browser = browser_trip(*trips.get(slice_, _NO_TRIP))
    return RouteLatencyDetail(
        service=service, window=window, since=since, until=until, available=True, bin_seconds=bin_seconds, trips_left_out=not with_trips,
        route=found[0] if found else None,
        series=series,
        slowest=slowest,
    )
