"""
The Latency page's Rust shadow section, read from ops.optimizer_shadows.

While the "Rust stream planner and trade finder" plan runs in shadow, the
backend asks the Rust service on features each question Python answers (the
Week desk's stream planner, the Team desk's streaming line, the trade finder)
and writes one row per comparison (backend/services/optimizer_shadows.py,
table from backend migration 0060): the verdict (same, tie, mismatch), or
failed / skipped, both sides' times and what differed. Here each question gets
its counts, both sides' percentiles over the compared rows and the median
speedup, and the newest mismatches and failures are listed. The queries share
one REPEATABLE READ snapshot. Blocking: call these through `run_in_db_thread`.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Optional

from db.base import db
from schemas.latency import LatencyWindow, ShadowEndpoint, ShadowIssue, ShadowOverview, ShadowTimes
from services.latency_service import window_bounds

# The questions in the order the page lists them; one the backend adds later follows A to Z.
ENDPOINTS = ("stream_plan", "stream_line", "trades_find")
ISSUES = 20

_COMPARED = "outcome IN ('same', 'tie', 'mismatch')"


def _times(column: str) -> str:
    return f"""
    percentile_cont(0.5) WITHIN GROUP (ORDER BY {column}) FILTER (WHERE {_COMPARED}),
    percentile_cont(0.95) WITHIN GROUP (ORDER BY {column}) FILTER (WHERE {_COMPARED}),
    avg({column}) FILTER (WHERE {_COMPARED})"""


_ENDPOINTS_SQL = f"""
SELECT endpoint,
    count(*),
    count(*) FILTER (WHERE outcome = 'same'),
    count(*) FILTER (WHERE outcome = 'tie'),
    count(*) FILTER (WHERE outcome = 'mismatch'),
    count(*) FILTER (WHERE outcome = 'failed'),
    count(*) FILTER (WHERE outcome = 'skipped'),
    {_times("python_ms")},
    {_times("rust_ms")},
    {_times("service_ms")},
    percentile_cont(0.5) WITHIN GROUP (ORDER BY python_ms / NULLIF(rust_ms, 0)) FILTER (WHERE {_COMPARED}),
    max(at)
FROM ops.optimizer_shadows
WHERE at >= %s AND at < %s
GROUP BY endpoint
"""

_ANSWERED_SQL = """
SELECT endpoint, answered, count(*)
FROM ops.optimizer_shadows
WHERE at >= %s AND at < %s
GROUP BY 1, 2
"""

_ISSUES_SQL = """
SELECT at, endpoint, outcome, answered, fields, python_ms, rust_ms, service_ms, error, context, detail, version
FROM ops.optimizer_shadows
WHERE at >= %s AND at < %s AND outcome IN ('mismatch', 'failed')
ORDER BY at DESC, id DESC
LIMIT %s
"""


def _available() -> bool:
    row = db.execute_sql("SELECT to_regclass('ops.optimizer_shadows')").fetchone()
    return row is not None and row[0] is not None


def _ms(value) -> Optional[float]:
    return None if value is None else round(float(value), 1)


def _times_of(p50, p95, mean) -> ShadowTimes:
    return ShadowTimes(p50_ms=_ms(p50), p95_ms=_ms(p95), mean_ms=_ms(mean))


def endpoint_row(row: tuple, answered: dict[str, int]) -> ShadowEndpoint:
    """A ShadowEndpoint from `_ENDPOINTS_SQL`'s columns, in their order."""
    (endpoint, runs, same, tie, mismatch, failed, skipped,
     py50, py95, pymean, ru50, ru95, rumean, sv50, sv95, svmean, speedup, last_at) = row
    same, tie, mismatch = int(same or 0), int(tie or 0), int(mismatch or 0)
    return ShadowEndpoint(
        endpoint=endpoint, runs=int(runs or 0), same=same, tie=tie, mismatch=mismatch,
        failed=int(failed or 0), skipped=int(skipped or 0), compared=same + tie + mismatch,
        python=_times_of(py50, py95, pymean), rust=_times_of(ru50, ru95, rumean),
        service=_times_of(sv50, sv95, svmean),
        speedup=None if speedup is None else round(float(speedup), 2),
        answered=answered, last_at=last_at,
    )


def order(endpoints: list[ShadowEndpoint]) -> list[ShadowEndpoint]:
    """The known questions first, in their order, each one there even with no rows; then any other A to Z."""
    found = {e.endpoint: e for e in endpoints}
    known = [found.get(name) or ShadowEndpoint(endpoint=name, runs=0, python=ShadowTimes(), rust=ShadowTimes(),
                                               service=ShadowTimes())
             for name in ENDPOINTS]
    return known + sorted((e for e in endpoints if e.endpoint not in ENDPOINTS), key=lambda e: e.endpoint)


def _dict(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def build_shadow(window: LatencyWindow, now: Optional[datetime] = None) -> ShadowOverview:
    since, until = window_bounds(window, now)
    if not _available():
        return ShadowOverview(window=window, since=since, until=until, available=False, endpoints=[], issues=[])
    with db.atomic(isolation_level="REPEATABLE READ"):
        answered: dict[str, dict[str, int]] = {}
        for endpoint, side, count in db.execute_sql(_ANSWERED_SQL, (since, until)):
            answered.setdefault(endpoint, {})[side] = int(count)
        endpoints = [endpoint_row(tuple(row), answered.get(row[0], {}))
                     for row in db.execute_sql(_ENDPOINTS_SQL, (since, until))]
        issues = [
            ShadowIssue(at=at, endpoint=endpoint, outcome=outcome, answered=side,
                        fields=[str(f) for f in (fields or [])], python_ms=_ms(python_ms), rust_ms=_ms(rust_ms),
                        service_ms=_ms(service_ms), error=error, context=_dict(context), detail=_dict(detail),
                        version=version)
            for at, endpoint, outcome, side, fields, python_ms, rust_ms, service_ms, error, context, detail, version
            in db.execute_sql(_ISSUES_SQL, (since, until, ISSUES))
        ]
    return ShadowOverview(window=window, since=since, until=until, available=True, endpoints=order(endpoints),
                          issues=issues)
