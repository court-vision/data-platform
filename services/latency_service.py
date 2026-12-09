"""
The Latency page's numbers, read from ops.request_timings.

The backend writes one row per request (backend/services/request_timings.py,
table from backend migration 0038): its route, status, total, and `parts`, the
total split into buckets that add up to it. Percentiles are computed by
Postgres; a route's parts are averaged per request, so they add up to its mean.
Each page's queries share one REPEATABLE READ snapshot, so rows the backend
writes meanwhile can't land in one aggregate and miss the next.

`network` ("espn.reply": ms) and `new_connections` (backend migration 0064)
are averaged over the requests that recorded them (the column is NULL on rows
from before), so a window that starts before the migration still splits each
bucket right; the network keys are nested by bucket. Until that migration has
run they are read as empty.

Time on our own network (backend migration 0065): `wire` is returned in the
units of `parts`. Each bucket's mean part is scaled by the share of that part
the requests that recorded `wire` spent on our own network, so a window that
starts before the migration still gives each bucket its right share. The trip
between the browser and the api comes from ops.browser_timings, joined by the
request's key, and is averaged over the requests a page sent a timing for.
Until that migration has run, both are read as empty.
Blocking: call these through `run_in_db_thread`.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Iterable, Optional

from db.base import db
from schemas.latency import (
    LatencyBin,
    LatencyOverview,
    LatencyStats,
    LatencyWindow,
    RouteLatency,
    RouteLatencyDetail,
    SlowRequest,
)

# Each window and the width of one slice of its time series.
WINDOWS: dict[str, tuple[timedelta, int]] = {
    "1h": (timedelta(hours=1), 300),
    "24h": (timedelta(hours=24), 3600),
    "7d": (timedelta(days=7), 6 * 3600),
    "30d": (timedelta(days=30), 86400),
}
SLOWEST = 20

_STATS = """
    count(*) AS requests,
    count(*) FILTER (WHERE status_code >= 500) AS errors,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) AS p50,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) AS p95,
    percentile_cont(0.99) WITHIN GROUP (ORDER BY duration_ms) AS p99,
    avg(duration_ms) AS mean,
    max(duration_ms) AS max
"""

_TOTALS_SQL = f"SELECT {_STATS} FROM ops.request_timings WHERE service = %s AND started_at >= %s AND started_at < %s"

_ROUTES_SQL = f"""
SELECT method, route, {_STATS}
FROM ops.request_timings
WHERE service = %s AND started_at >= %s AND started_at < %s {{only}}
GROUP BY method, route
"""

# Sum of each bucket per route; divided by the route's requests for the mean.
_MAP_SUMS_SQL = """
SELECT t.method, t.route, kv.key, sum(kv.value::double precision)
FROM ops.request_timings t CROSS JOIN LATERAL jsonb_each_text(t.{column}) kv
WHERE t.service = %s AND t.started_at >= %s AND t.started_at < %s {only}
GROUP BY 1, 2, 3
"""

_ONLY_ROUTE = "AND method = %s AND route = %s"

# Requests per route that recorded their phases on the wire (backend migration 0064 on).
_WIRED_SQL = """
SELECT method, route, count(*)
FROM ops.request_timings
WHERE service = %s AND started_at >= %s AND started_at < %s AND network IS NOT NULL {only}
GROUP BY method, route
"""

# Requests per route that recorded their time on our own network (backend migration 0065 on).
_WIRE_COUNT_SQL = """
SELECT method, route, count(*)
FROM ops.request_timings
WHERE service = %s AND started_at >= %s AND started_at < %s AND wire IS NOT NULL {only}
GROUP BY method, route
"""

# Per route and bucket over the requests that recorded their time on our own network (backend
# migration 0065 on): run on `wire`, and on `parts` for the share of each part that was wire.
_WIRED_SUMS_SQL = """
SELECT t.method, t.route, kv.key, sum(kv.value::double precision)
FROM ops.request_timings t CROSS JOIN LATERAL jsonb_each_text(t.{column}) kv
WHERE t.service = %s AND t.started_at >= %s AND t.started_at < %s AND t.wire IS NOT NULL {only}
GROUP BY 1, 2, 3
"""

# The browser's own timing of each route's requests, joined by the request's key.
_BROWSER_SQL = """
SELECT t.method, t.route, count(*), sum(b.setup_ms), sum(b.transit_ms), sum(b.queued_ms)
FROM ops.request_timings t JOIN ops.browser_timings b ON b.request_key = t.request_key
WHERE t.service = %s AND t.started_at >= %s AND t.started_at < %s {only}
GROUP BY 1, 2
"""

_SERIES_WIRED_SQL = """
SELECT floor(extract(epoch FROM t.started_at) / %s)::bigint AS slice, kv.key, sum(kv.value::double precision)
FROM ops.request_timings t CROSS JOIN LATERAL jsonb_each_text(t.{column}) kv
WHERE t.service = %s AND t.started_at >= %s AND t.started_at < %s AND t.method = %s AND t.route = %s
    AND t.wire IS NOT NULL
GROUP BY 1, 2
"""

_SERIES_BROWSER_SQL = """
SELECT floor(extract(epoch FROM t.started_at) / %s)::bigint AS slice,
    count(*), sum(b.setup_ms), sum(b.transit_ms), sum(b.queued_ms)
FROM ops.request_timings t JOIN ops.browser_timings b ON b.request_key = t.request_key
WHERE t.service = %s AND t.started_at >= %s AND t.started_at < %s AND t.method = %s AND t.route = %s
GROUP BY 1
"""

_SERIES_SQL = """
SELECT floor(extract(epoch FROM started_at) / %s)::bigint AS slice,
    count(*) AS requests,
    count(*) FILTER (WHERE status_code >= 500) AS errors,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) AS p50,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) AS p95
FROM ops.request_timings
WHERE service = %s AND started_at >= %s AND started_at < %s AND method = %s AND route = %s
GROUP BY slice
"""

_SERIES_PARTS_SQL = """
SELECT floor(extract(epoch FROM t.started_at) / %s)::bigint AS slice, kv.key, sum(kv.value::double precision)
FROM ops.request_timings t CROSS JOIN LATERAL jsonb_each_text(t.parts) kv
WHERE t.service = %s AND t.started_at >= %s AND t.started_at < %s AND t.method = %s AND t.route = %s
GROUP BY 1, 2
"""

_SLOWEST_SQL = """
SELECT t.started_at, t.duration_ms, t.status_code, t.parts, t.calls, {network}, {ours}, t.trace_id, t.version
FROM ops.request_timings t {join}
WHERE t.service = %s AND t.started_at >= %s AND t.started_at < %s AND t.method = %s AND t.route = %s
ORDER BY t.duration_ms DESC
LIMIT %s
"""
_SLOWEST_OURS = (
    "t.wire, CASE WHEN b.request_key IS NULL THEN NULL ELSE"
    " jsonb_build_object('setup', b.setup_ms, 'transit', b.transit_ms, 'queued', b.queued_ms) END"
)
_SLOWEST_BROWSER_JOIN = "LEFT JOIN ops.browser_timings b ON b.request_key = t.request_key"


def window_bounds(window: LatencyWindow, now: Optional[datetime] = None) -> tuple[datetime, datetime]:
    """The window as [since, until): every query counts rows from `since` up to, not including, `until`."""
    until = now or datetime.now(timezone.utc)
    return until - WINDOWS[window][0], until


def _available() -> bool:
    row = db.execute_sql("SELECT to_regclass('ops.request_timings')").fetchone()
    return row is not None and row[0] is not None


# The columns backend migration 0064 adds.
NETWORK_COLUMNS = ("network", "new_connections")
# The columns backend migration 0065 adds, with ops.browser_timings.
OURS_COLUMNS = ("wire", "request_key")


def _has_columns(names: tuple[str, ...]) -> bool:
    row = db.execute_sql(
        "SELECT count(*) FROM information_schema.columns"
        " WHERE table_schema = 'ops' AND table_name = 'request_timings' AND column_name IN %s",
        (names,),
    ).fetchone()
    return row is not None and row[0] == len(names)


def _has_network() -> bool:
    return _has_columns(NETWORK_COLUMNS)


def _has_ours() -> bool:
    """Whether backend migration 0065 has run: `wire`, `request_key` and ops.browser_timings."""
    if not _has_columns(OURS_COLUMNS):
        return False
    row = db.execute_sql("SELECT to_regclass('ops.browser_timings')").fetchone()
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


def _snapshot():
    """One snapshot for a page's several queries: a route's parts, calls and stats count the same rows."""
    return db.atomic(isolation_level="REPEATABLE READ")


def _routes(
    service: str,
    since: datetime,
    until: datetime,
    only: Optional[tuple[str, str]] = None,
) -> list[RouteLatency]:
    clause = _ONLY_ROUTE if only else ""
    params = (service, since, until, *(only or ()))
    wired = _has_network()
    columns = ("parts", "calls", *(NETWORK_COLUMNS if wired else ()))
    sums: dict[str, dict[tuple[str, str], dict[str, float]]] = {column: {} for column in columns}
    for column in sums:
        for method, route, key, total in db.execute_sql(_MAP_SUMS_SQL.format(column=column, only=clause), params):
            sums[column].setdefault((method, route), {})[key] = float(total or 0)
    timed_by_phase: dict[tuple[str, str], int] = {}
    if wired:
        timed_by_phase = {(m, r): int(n) for m, r, n in db.execute_sql(_WIRED_SQL.format(only=clause), params)}
    ours = _has_ours()
    wired_sums: dict[str, dict[tuple[str, str], dict[str, float]]] = {"wire": {}, "parts": {}}
    trips: dict[tuple[str, str], tuple[int, float, float, float]] = {}
    timed_by_wire: dict[tuple[str, str], int] = {}
    if ours:
        timed_by_wire = {(m, r): int(n) for m, r, n in db.execute_sql(_WIRE_COUNT_SQL.format(only=clause), params)}
        for column in wired_sums:
            sql = _WIRED_SUMS_SQL.format(column=column, only=clause)
            for method, route, key, total in db.execute_sql(sql, params):
                wired_sums[column].setdefault((method, route), {})[key] = float(total or 0)
        for method, route, n, setup, transit, queued in db.execute_sql(_BROWSER_SQL.format(only=clause), params):
            trips[(method, route)] = (int(n), float(setup or 0), float(transit or 0), float(queued or 0))

    routes = []
    for method, route, *columns in db.execute_sql(_ROUTES_SQL.format(only=clause), params):
        base = stats(columns)
        key = (method, route)
        timed = timed_by_phase.get(key, 0)
        parts = per_request(sums["parts"].get(key, {}), base.requests)
        trip = trips.get(key, (0, 0.0, 0.0, 0.0))
        routes.append(RouteLatency(
            **base.model_dump(), method=method, route=route,
            parts=parts,
            calls=per_request(sums["calls"].get(key, {}), base.requests, digits=2),
            network_requests=timed,
            network=nest(per_request(sums.get("network", {}).get(key, {}), timed)),
            # Not rounded: a busy route opens one connection in thousands, or millions, of requests.
            new_connections={b: n / timed for b, n in sums.get("new_connections", {}).get(key, {}).items()
                             if n > 0 and timed > 0},
            open_ms=opening(sums.get("network", {}).get(key, {}), sums.get("new_connections", {}).get(key, {})),
            wire=on_wire(parts, wired_sums["wire"].get(key, {}), wired_sums["parts"].get(key, {})),
            wire_requests=timed_by_wire.get(key, 0),
            browser=browser_trip(*trip),
            browser_requests=trip[0],
        ))
    routes.sort(key=lambda r: (-total_time(r), r.route, r.method))
    return routes


def build_overview(window: LatencyWindow, service: str = "api", now: Optional[datetime] = None) -> LatencyOverview:
    since, until = window_bounds(window, now)
    if not _available():
        return LatencyOverview(service=service, window=window, since=since, until=until, available=False,
                               totals=LatencyStats(), routes=[])
    with _snapshot():
        totals = stats(db.execute_sql(_TOTALS_SQL, (service, since, until)).fetchone())
        routes = _routes(service, since, until)
    return LatencyOverview(service=service, window=window, since=since, until=until, available=True,
                           totals=totals, routes=routes)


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


def build_route(
    method: str,
    route: str,
    window: LatencyWindow,
    service: str = "api",
    now: Optional[datetime] = None,
) -> RouteLatencyDetail:
    since, until = window_bounds(window, now)
    bin_seconds = WINDOWS[window][1]
    if not _available():
        return RouteLatencyDetail(service=service, window=window, since=since, until=until, available=False,
                                  bin_seconds=bin_seconds, route=None, series=[], slowest=[])

    params = (service, since, until, method, route)
    with _snapshot():
        found = _routes(service, since, until, only=(method, route))
        rows = {int(s): tuple(rest) for s, *rest in db.execute_sql(_SERIES_SQL, (bin_seconds, *params))}
        parts: dict[int, dict[str, float]] = {}
        for slice_, key, total in db.execute_sql(_SERIES_PARTS_SQL, (bin_seconds, *params)):
            parts.setdefault(int(slice_), {})[key] = float(total or 0)
        ours = _has_ours()
        wired: dict[str, dict[int, dict[str, float]]] = {"wire": {}, "parts": {}}
        trips: dict[int, tuple[int, float, float, float]] = {}
        if ours:
            for column in wired:
                for slice_, key, total in db.execute_sql(_SERIES_WIRED_SQL.format(column=column),
                                                         (bin_seconds, *params)):
                    wired[column].setdefault(int(slice_), {})[key] = float(total or 0)
            for slice_, n, setup, transit, queued in db.execute_sql(_SERIES_BROWSER_SQL, (bin_seconds, *params)):
                trips[int(slice_)] = (int(n), float(setup or 0), float(transit or 0), float(queued or 0))
        network = "t.network, t.new_connections" if _has_network() else "'{}'::jsonb, '{}'::jsonb"
        sql = _SLOWEST_SQL.format(
            network=network,
            ours=_SLOWEST_OURS if ours else "'{}'::jsonb, NULL::jsonb",
            join=_SLOWEST_BROWSER_JOIN if ours else "",
        )
        slowest = [
            SlowRequest(started_at=started_at, duration_ms=round(duration, 1), status_code=status,
                        parts=dict(p or {}), calls=dict(c or {}), network=nest(dict(n or {})),
                        new_connections=dict(nc or {}), wire=dict(w or {}), browser=dict(b or {}),
                        trace_id=trace_id, version=version)
            for started_at, duration, status, p, c, n, nc, w, b, trace_id, version
            in db.execute_sql(sql, (*params, SLOWEST))
        ]
    series = fill_series(since, until, bin_seconds, rows, parts)
    for slice_bin in series:
        slice_ = int(slice_bin.at.timestamp()) // bin_seconds
        slice_bin.wire = on_wire(slice_bin.parts, wired["wire"].get(slice_, {}), wired["parts"].get(slice_, {}))
        slice_bin.browser = browser_trip(*trips.get(slice_, (0, 0.0, 0.0, 0.0)))
    return RouteLatencyDetail(
        service=service, window=window, since=since, until=until, available=True, bin_seconds=bin_seconds,
        route=found[0] if found else None,
        series=series,
        slowest=slowest,
    )
