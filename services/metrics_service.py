"""
The Metrics page's numbers, read from the four tables the metrics proxy writes (the repo moxie, the backend's migration
0089): what each service measures, the daily totals, the points themselves and the alerts.

Counts and percentiles come from the daily totals, which are kept for good, so a window can reach further back than the
points do. Only the latest points and the reasons are read from the points. A day is a UTC day, as the proxy counts it.

Blocking: call these through `run_in_db_thread`.
"""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from typing import Iterable, Mapping, Optional

from db.base import db
from schemas.metrics import (
    MetricAlert,
    MetricDay,
    MetricDetail,
    MetricPoint,
    MetricReason,
    MetricRule,
    MetricsOverview,
    MetricSubject,
    MetricSummary,
    MetricsWindow,
    Outcome,
)

DAYS: dict[str, int] = {"7d": 7, "30d": 30, "90d": 90}
STEPS = 8           # buckets each time a value doubles, as the proxy cuts them (moxie's internal/store/days.go)
LATEST_POINTS = 100
REASONS = 20
CLOSED_ALERTS = 100

_ALERT = """
    id, service, metric, subject, level, title, what_to_do, why, opened_at, last_at, failures, closed_at, closed_by, quiet,
    told_open_at
"""


def window_days(window: MetricsWindow, now: Optional[datetime] = None) -> list[date]:
    """Every day of the window, today's included, oldest first."""
    today = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).date()
    return [today - timedelta(days=back) for back in reversed(range(DAYS[window]))]


def percentile(buckets: Mapping[str, int], share: float) -> Optional[float]:
    """The value that `share` of them are at or under, from a histogram: the middle of the bucket it falls in. Bucket
    `b<n>` holds 2^(n/8) up to 2^((n+1)/8), and "0" what is not above zero."""
    sized = sorted((float("-inf") if key == "0" else int(key[1:]), n) for key, n in buckets.items())
    wanted = share * sum(n for _, n in sized)
    seen = 0
    for step, n in sized:
        seen += n
        if n and seen >= wanted:
            return 2 ** ((step + 0.5) / STEPS)          # 0.0 for the bucket of what is not above zero
    return None


def _sizes(buckets: Mapping[str, int], longest: Optional[float]) -> dict[str, Optional[float]]:
    """p50, p95 and the longest. The middle of a bucket can be past the largest value in it, so that is the most either
    of them can be."""
    found = {"p50": percentile(buckets, 0.5), "p95": percentile(buckets, 0.95)}
    if longest is not None:
        found = {name: value if value is None else min(value, longest) for name, value in found.items()}
    return {**found, "longest": longest}


# Both tables are read by (service, metric); `{by}` is what else a line is of.
_COUNTS_SQL = """
SELECT service, metric, {by}, sum(ok), sum(refused), sum(failed), max(longest), max(day)
FROM ops.metric_days
WHERE day >= %s AND day <= %s {{only}}
GROUP BY service, metric, {by}
"""
_DAYS_SQL = _COUNTS_SQL.format(by="day")
_SUBJECTS_SQL = _COUNTS_SQL.format(by="subject")

_BUCKETS_SQL = """
SELECT d.service, d.metric, {by}, b.key, sum(b.value::bigint)
FROM ops.metric_days d CROSS JOIN LATERAL jsonb_each_text(d.buckets) b
WHERE d.day >= %s AND d.day <= %s {{only}}
GROUP BY 1, 2, 3, 4
"""
_METRIC_BUCKETS_SQL = _BUCKETS_SQL.format(by="''")
_SUBJECT_BUCKETS_SQL = _BUCKETS_SQL.format(by="d.subject")

_ONLY = "AND service = %s AND metric = %s"
_ONLY_DECLARED = "AND service = %s AND name = %s"

# The last day of each, however long ago: a metric that went quiet says since when.
_METRICS_SQL = """
SELECT m.service, m.name, m.about, m.subject, m.unit, m.rules, m.gone_at,
       (SELECT max(d.day) FROM ops.metric_days d WHERE d.service = m.service AND d.metric = m.name)
FROM ops.metrics m
WHERE true {only}
ORDER BY m.gone_at IS NOT NULL, m.service, m.name
"""

# Every open one, however many: only those that are over are cut short.
_OPEN_ALERTS_SQL = f"SELECT {_ALERT} FROM ops.alerts WHERE closed_at IS NULL {{only}} ORDER BY opened_at DESC"
_CLOSED_ALERTS_SQL = f"""
SELECT {_ALERT}, count(*) OVER () AS closed_in_all FROM ops.alerts
WHERE closed_at >= %s {{only}}
ORDER BY closed_at DESC
LIMIT {CLOSED_ALERTS}
"""

_POINTS_SQL = f"""
SELECT id, at, subject, outcome, value, stands_for, labels, why, detail
FROM ops.metric_points
WHERE day >= %s AND service = %s AND metric = %s {{outcome}}
ORDER BY at DESC
LIMIT {LATEST_POINTS}
"""

_REASONS_SQL = f"""
SELECT outcome, why, sum(stands_for), max(at)
FROM ops.metric_points
WHERE day >= %s AND service = %s AND metric = %s AND outcome <> 'ok' AND why IS NOT NULL
GROUP BY outcome, why
ORDER BY 3 DESC, 4 DESC
LIMIT {REASONS}
"""


def metrics_available() -> bool:
    row = db.execute_sql("SELECT to_regclass('ops.metric_days')").fetchone()
    return bool(row and row[0])


def snapshot():
    """One snapshot for a page's several queries, so its counts, days and alerts are of the same moment."""
    return db.atomic(isolation_level="REPEATABLE READ")


def _alerts(since: date, one: tuple[str, ...] = ()) -> tuple[list[MetricAlert], int]:
    """The open ones, then the latest of those that closed since; and how many closed in all."""
    only, midnight = _ONLY if one else "", datetime.combine(since, time.min, timezone.utc)
    found, closed = [], 0
    for sql, bounds in ((_OPEN_ALERTS_SQL, one), (_CLOSED_ALERTS_SQL, (midnight, *one))):
        cursor = db.execute_sql(sql.format(only=only), bounds)
        names = [column[0] for column in cursor.description]
        for row in cursor.fetchall():
            alert = dict(zip(names, row))
            closed = alert.pop("closed_in_all", closed)
            found.append(MetricAlert(**alert))
    return found, closed


def _histograms(rows: Iterable[tuple]) -> dict[tuple, Counter]:
    found: dict[tuple, Counter] = {}
    for service, metric, by, key, n in rows:
        found.setdefault((service, metric, by), Counter())[key] += int(n)
    return found


def _metrics(days: list[date], one: tuple[str, ...] = ()) -> list[MetricSummary]:
    """Every metric, or the `one` of a service and a name."""
    only, bounds = _ONLY if one else "", (days[0], days[-1])
    by_day: dict[tuple[str, str], dict[date, tuple]] = {}
    for service, metric, day, ok, refused, failed, longest, _ in db.execute_sql(_DAYS_SQL.format(only=only), (*bounds, *one)):
        by_day.setdefault((service, metric), {})[day] = (int(ok), int(refused), int(failed), longest)
    sizes = _histograms(db.execute_sql(_METRIC_BUCKETS_SQL.format(only=only), (*bounds, *one)))
    found = []
    declared = _METRICS_SQL.format(only=_ONLY_DECLARED if one else "")
    for service, name, about, subject, unit, rules, gone_at, last_day in db.execute_sql(declared, one):
        seen = by_day.get((service, name), {})
        longest = max((row[3] for row in seen.values() if row[3] is not None), default=None)
        series = [MetricDay(day=day, ok=row[0], refused=row[1], failed=row[2])
                  for day in days for row in [seen.get(day, (0, 0, 0, None))]]
        found.append(MetricSummary(
            service=service, name=name, about=about, subject=subject, unit=unit, gone_at=gone_at, last_day=last_day,
            rules=[MetricRule(**rule) for rule in rules], days=series, ok=sum(d.ok for d in series),
            refused=sum(d.refused for d in series), failed=sum(d.failed for d in series),
            **_sizes(sizes.get((service, name, ""), {}), longest)))
    return found


def build_overview(window: MetricsWindow, now: Optional[datetime] = None) -> MetricsOverview:
    """Everything that is measured, over the window, and the alerts that were open in it."""
    days = window_days(window, now)
    found = MetricsOverview(window=window, since=days[0], until=days[-1], available=metrics_available())
    if found.available:
        with snapshot():
            found.alerts, found.closed_alerts = _alerts(days[0])
            found.metrics = _metrics(days)
    return found


def _subjects(days: list[date], one: tuple[str, str]) -> list[MetricSubject]:
    bounds = (days[0], days[-1])
    sizes = _histograms(db.execute_sql(_SUBJECT_BUCKETS_SQL.format(only=_ONLY), (*bounds, *one)))
    found = [MetricSubject(subject=subject, ok=int(ok), refused=int(refused), failed=int(failed), last_day=last_day,
                           **_sizes(sizes.get((service, metric, subject), {}), longest))
             for service, metric, subject, ok, refused, failed, longest, last_day
             in db.execute_sql(_SUBJECTS_SQL.format(only=_ONLY), (*bounds, *one))]
    return sorted(found, key=lambda s: (-s.failed, -(s.ok + s.refused + s.failed), s.subject))


def build_metric(service: str, name: str, window: MetricsWindow, outcome: Optional[Outcome] = None,
                 now: Optional[datetime] = None) -> MetricDetail:
    """One metric: by day, by subject, why things went wrong, and its latest points (of one outcome, when asked)."""
    days = window_days(window, now)
    found = MetricDetail(window=window, since=days[0], until=days[-1], available=metrics_available())
    if not found.available:
        return found
    one = (service, name)
    with snapshot():
        found.metric = next(iter(_metrics(days, one)), None)
        if found.metric is None:
            return found
        found.alerts, found.closed_alerts = _alerts(days[0], one)
        found.subjects = _subjects(days, one)
        found.reasons = [MetricReason(outcome=ended, why=why, points=int(n), last_at=last_at)
                         for ended, why, n, last_at in db.execute_sql(_REASONS_SQL, (days[0], *one))]
        latest = _POINTS_SQL.format(outcome="AND outcome = %s" if outcome else "")
        found.points = [
            MetricPoint(id=str(id_), at=at, subject=subject, outcome=ended, value=value, stands_for=stands_for,
                        labels=labels or {}, why=why, detail=detail)
            for id_, at, subject, ended, value, stands_for, labels, why, detail
            in db.execute_sql(latest, (days[0], *one, *((outcome,) if outcome else ())))]
    return found
