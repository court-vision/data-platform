"""
What our services measure about themselves, for the Overview and a metric's own page, read from the four tables the metrics
proxy writes (the repo moxie, the backend's migration 0089): what each service measures, the daily totals, the points
themselves and the alerts.

Counts and percentiles come from the daily totals, which are kept for good, so a window can reach further back than the
points do. The latest points, the reasons and the last 24 hours are read from the points, no more of them than
services/metric_reads.py allows. A day is a UTC day, as the proxy counts it.

Blocking: call these through `run_in_db_thread`.
"""

from __future__ import annotations

from bisect import bisect_right
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from itertools import accumulate, groupby
from math import ceil, floor
from typing import Any, Iterable, Mapping, Optional

from db.base import db
from schemas.metrics import (
    Hardware,
    HardwareSlice,
    HardwareWindow,
    MetricAlert,
    MetricDay,
    MetricDetail,
    MetricNow,
    MetricPoint,
    MetricReason,
    MetricRule,
    MetricsNow,
    MetricsOverview,
    MetricSubject,
    MetricSummary,
    MetricsWindow,
    Outcome,
    ServiceUp,
)
from services.metric_reads import READ_AT_MOST, snapshot

DAYS: dict[str, int] = {"7d": 7, "30d": 30, "90d": 90}
STEPS = 8           # buckets each time a value doubles, as the proxy cuts them (moxie's internal/store/days.go)
LATEST_POINTS = 100
REASONS = 20
CLOSED_ALERTS = 100
HOURS = 24
SLICE = timedelta(minutes=15)       # a service says what it takes every five minutes: long enough that none is missing by chance
# gofer's watcher says how each service is every ten minutes, and at once when that changes. After two that didn't come we
# don't know: the watcher or the metrics proxy is silent, not the service.
UP_FOR = timedelta(minutes=25)

# The third word of an alert's key is its rule, whose kind is up to the colon (moxie's internal/rules)
_ALERT = """
    id, split_part(split_part(key, ' ', 3), ':', 1) AS kind, service, metric, subject, level, title, what_to_do, why, opened_at, last_at, failures, closed_at, closed_by, quiet,
    told_open_at
"""


def window_days(window: MetricsWindow, now: Optional[datetime] = None) -> list[date]:
    """Every day of the window, today's included, oldest first."""
    today = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).date()
    return [today - timedelta(days=back) for back in reversed(range(DAYS[window]))]


def percentile(buckets: Mapping[str, int], share: float) -> Optional[float]:
    """The value that `share` of them are at or under, from a histogram, which takes a value for the middle of its bucket.
    Between two values it goes that far from the one to the other, as Postgres' percentile_cont does with the points. Bucket
    `b<n>` holds 2^(n/8) up to 2^((n+1)/8), and "0" what is not above zero."""
    sized = sorted((float("-inf") if key == "0" else int(key[1:]), n) for key, n in buckets.items())
    ends = list(accumulate(n for _, n in sized))
    if not ends or not ends[-1]:
        return None
    place = share * (ends[-1] - 1)
    under, over = (2 ** ((sized[bisect_right(ends, nth)][0] + 0.5) / STEPS)     # 0.0 for the bucket of what is not above zero
                   for nth in (floor(place), ceil(place)))
    return under + (over - under) * (place - floor(place))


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

# Points are found by day, by subject and by time, not by how they ended. The daily totals say which subjects had some that ended
# some way, and on which days. Those are looked up one by one (LIMIT and OFFSET keep them apart): asked for all the days and all the
# subjects at once, Postgres would read a busy subject on every day because it failed on one.
_WHERE_THEY_ARE_SQL = """
SELECT day, subject, points, {ended} FROM ops.metric_days
WHERE day >= %s AND service = %s AND metric = %s AND {ended} > 0
ORDER BY day DESC
"""
_THERE = """
FROM unnest(%(days)s::date[], %(subjects)s::text[]) AS there (day, subject)
CROSS JOIN LATERAL (
    SELECT * FROM ops.metric_points AS p
    WHERE p.day = there.day AND p.service = %(service)s AND p.metric = %(metric)s AND p.subject = there.subject AND {which}
) AS point
"""

_POINTS_SQL = f"""
SELECT id, at, point.subject, outcome, value, stands_for, labels, why, detail
{_THERE.format(which=f"(%(outcome)s::text IS NULL OR outcome = %(outcome)s::text) ORDER BY at DESC LIMIT {LATEST_POINTS}")}
ORDER BY at DESC
LIMIT {LATEST_POINTS}
"""

_REASONS_SQL = f"""
SELECT outcome, why, sum(stands_for), max(at)
{_THERE.format(which="outcome <> 'ok' AND why IS NOT NULL OFFSET 0")}
GROUP BY outcome, why
ORDER BY 3 DESC, 4 DESC
LIMIT {REASONS}
"""

# The last 24 hours, from the points. The day picks the table's partitions.
_LATELY = "day >= (%(since)s AT TIME ZONE 'UTC')::date AND at > %(since)s AND at <= %(until)s"

_HOURS_SQL = f"""
SELECT service, metric, ceil(extract(epoch FROM at - %(since)s) / 3600)::int - 1,
       sum(stands_for) FILTER (WHERE outcome = 'ok'), sum(stands_for) FILTER (WHERE outcome = 'refused'),
       sum(stands_for) FILTER (WHERE outcome = 'failed'), max(at)
FROM ops.metric_points
WHERE {_LATELY}
GROUP BY 1, 2, 3
"""

_LATELY_SIZES_SQL = f"""
SELECT service, metric, percentile_cont(0.5) WITHIN GROUP (ORDER BY value), percentile_cont(0.95) WITHIN GROUP (ORDER BY value),
       max(value)
FROM ops.metric_points
WHERE {_LATELY} AND value IS NOT NULL
GROUP BY 1, 2
"""

_UP_SQL = f"""
SELECT DISTINCT ON (service, subject) CASE service WHEN 'watcher' THEN subject ELSE 'postgres' END, at, outcome, value, why
FROM ops.metric_points
WHERE {_LATELY} AND ((service = 'watcher' AND metric = 'service.up')
                     OR (service = 'data-platform' AND metric = 'health' AND subject = 'database'))
ORDER BY service, subject, at DESC
"""

# What every container takes, a service's own word for itself and data-platform's for Postgres. Each service counts once in a
# slice or a day, with the mean of what it said: added up as they are, one that spoke three times would count for three.
_MEMORY = ("service.memory", "database.memory")
_CPU = ("service.cpu", "database.cpu")

_HARDWARE_SQL = """
SELECT slice, sum(mean) FILTER (WHERE metric = ANY(%(memory)s)), sum(mean) FILTER (WHERE metric = ANY(%(cpu)s)),
       count(DISTINCT (service, split_part(metric, '.', 1)))
FROM ({means}) AS said
GROUP BY slice
"""
# By service and by metric, as the points' index has them, so that nobody else's are read.
_HARDWARE_LATELY_SQL = _HARDWARE_SQL.format(means=f"""
    SELECT ceil(extract(epoch FROM p.at - %(since)s) / %(seconds)s)::int - 1 AS slice, p.service, p.metric, avg(p.value) AS mean
    FROM ops.metrics AS m
    CROSS JOIN LATERAL (
        SELECT * FROM ops.metric_points WHERE service = m.service AND metric = m.name AND {_LATELY} AND value IS NOT NULL
    ) AS p
    WHERE m.name = ANY(%(memory)s || %(cpu)s)
    GROUP BY 1, 2, 3
""")
_HARDWARE_DAYS_SQL = _HARDWARE_SQL.format(means="""
    SELECT day AS slice, service, metric, sum(total) / sum("values") AS mean
    FROM ops.metric_days
    WHERE day >= %(since)s AND day <= %(until)s AND metric = ANY(%(memory)s || %(cpu)s) AND "values" > 0
    GROUP BY 1, 2, 3
""")

_UNITS_SQL = "SELECT service, name, unit FROM ops.metrics WHERE gone_at IS NULL ORDER BY service, name"


def metrics_available() -> bool:
    row = db.execute_sql("SELECT to_regclass('ops.metric_days')").fetchone()
    return bool(row and row[0])


def _open_alerts(one: tuple[str, ...] = ()) -> list[MetricAlert]:
    return [MetricAlert(**row) for row in _named(_OPEN_ALERTS_SQL.format(only=_ONLY if one else ""), one)]


def _alerts(since: date, one: tuple[str, ...] = ()) -> tuple[list[MetricAlert], int]:
    """The open ones, then the latest of those that closed since; and how many closed in all."""
    midnight = datetime.combine(since, time.min, timezone.utc)
    closed = _named(_CLOSED_ALERTS_SQL.format(only=_ONLY if one else ""), (midnight, *one))
    in_all = [row.pop("closed_in_all") for row in closed]
    return _open_alerts(one) + [MetricAlert(**row) for row in closed], max(in_all, default=0)


def _named(sql: str, params: tuple) -> list[dict[str, Any]]:
    cursor = db.execute_sql(sql, params)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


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


def _lately(bounds: Mapping[str, datetime], units: Mapping[tuple[str, str], str]) -> list[MetricNow]:
    """Every metric that somebody still measures and that had a point, by service and name."""
    sizes = {(service, metric): rest for service, metric, *rest in db.execute_sql(_LATELY_SIZES_SQL, bounds)}
    found: dict[tuple[str, str], MetricNow] = {}
    for service, metric, hour, ok, refused, failed, last_at in db.execute_sql(_HOURS_SQL, bounds):
        key = (service, metric)
        if key not in units:
            continue
        p50, p95, longest = sizes.get(key, (None, None, None))
        now = found.setdefault(key, MetricNow(service=service, name=metric, unit=units[key], last_at=last_at, p50=p50, p95=p95,
                                              longest=longest, hours=[0] * HOURS, failed_hours=[0] * HOURS))
        counts = [int(n or 0) for n in (ok, refused, failed)]
        now.ok, now.refused, now.failed = now.ok + counts[0], now.refused + counts[1], now.failed + counts[2]
        now.hours[hour], now.failed_hours[hour] = sum(counts), counts[2]
        now.last_at = max(now.last_at, last_at)
    return [found[key] for key in sorted(found)]


def _up(bounds: Mapping[str, datetime], until: datetime) -> list[ServiceUp]:
    found = []
    for service, at, outcome, ms, why in db.execute_sql(_UP_SQL, bounds):
        state = "unknown" if until - at > UP_FOR else "up" if outcome == "ok" else "down"
        found.append(ServiceUp(service=service, state=state, at=at, ms=ms, why=why))
    return sorted(found, key=lambda up: up.service)


def build_now(now: Optional[datetime] = None) -> MetricsNow:
    """The last 24 hours of every service: whether it is up, what it measured and hour by hour how much of it failed, and
    what is wrong now."""
    until = now or datetime.now(timezone.utc)
    since = until - timedelta(hours=HOURS)
    bounds = {"since": since, "until": until}
    found = MetricsNow(since=since, until=until, available=metrics_available())
    if found.available:
        with snapshot():
            units = {(service, name): unit for service, name, unit in db.execute_sql(_UNITS_SQL)}
            found.services = sorted({service for service, _ in units})
            found.up = _up(bounds, until)
            found.metrics = _lately(bounds, units)
            found.alerts = _open_alerts()
    return found


def build_hardware(window: HardwareWindow, now: Optional[datetime] = None) -> Hardware:
    """What every service took together: of the last 24 hours a quarter of an hour at a time, from the points, and of more
    than that a day at a time, from the daily totals."""
    until = now or datetime.now(timezone.utc)
    asked: dict[str, Any] = {"memory": list(_MEMORY), "cpu": list(_CPU)}
    starts: dict[Any, datetime]
    if window == "24h":
        length, since = SLICE, until - timedelta(hours=HOURS)
        starts = {nth: since + nth * SLICE for nth in range(timedelta(hours=HOURS) // SLICE)}
        sql, asked = _HARDWARE_LATELY_SQL, {**asked, "since": since, "until": until, "seconds": SLICE.total_seconds()}
    else:
        length, days = timedelta(days=1), window_days(window, until)
        starts = {day: datetime.combine(day, time.min, timezone.utc) for day in days}
        sql, asked = _HARDWARE_DAYS_SQL, {**asked, "since": days[0], "until": days[-1]}
    found = Hardware(window=window, available=metrics_available(), slice_seconds=int(length.total_seconds()))
    if found.available:
        with snapshot():
            said = {slice_: rest for slice_, *rest in db.execute_sql(sql, asked)}
        for slice_, at in starts.items():
            memory, cpu, services = said.get(slice_, (None, None, 0))
            found.slices.append(HardwareSlice(at=at, memory=memory, cpu=cpu, services=services))
    return found


def _subjects(days: list[date], one: tuple[str, str]) -> list[MetricSubject]:
    bounds = (days[0], days[-1])
    sizes = _histograms(db.execute_sql(_SUBJECT_BUCKETS_SQL.format(only=_ONLY), (*bounds, *one)))
    found = [MetricSubject(subject=subject, ok=int(ok), refused=int(refused), failed=int(failed), last_day=last_day,
                           **_sizes(sizes.get((service, metric, subject), {}), longest))
             for service, metric, subject, ok, refused, failed, longest, last_day
             in db.execute_sql(_SUBJECTS_SQL.format(only=_ONLY), (*bounds, *one))]
    return sorted(found, key=lambda s: (-s.failed, -(s.ok + s.refused + s.failed), s.subject))


def _where_they_are(since: date, one: tuple[str, str], ended: str, enough: Optional[int] = None) -> tuple[dict[str, Any], date]:
    """Which subjects had points that `ended` that way on which days, as the queries of points take them, and the day they reach
    back to. The days are whole and the newest, as many as it takes to have `enough`, and no more than hold READ_AT_MOST points
    to read; the newest one always counts."""
    days: list[date] = []           # a day and a subject at each place
    subjects: list[str] = []
    to_read = found = 0
    reach = since
    rows = db.execute_sql(_WHERE_THEY_ARE_SQL.format(ended=ended), (since, *one)).fetchall()
    for day, group in groupby(rows, key=lambda row: row[0]):
        of_day = list(group)
        to_read += sum(points for _, _, points, _ in of_day)
        if days and (to_read > READ_AT_MOST or (enough is not None and found >= enough)):
            reach = days[-1]
            break
        days += [day] * len(of_day)
        subjects += [subject for _, subject, _, _ in of_day]
        found += sum(n for *_, n in of_day)
    return {"days": days, "subjects": subjects, "service": one[0], "metric": one[1]}, reach


def _latest(since: date, one: tuple[str, str], outcome: Optional[Outcome]) -> tuple[list[MetricPoint], date]:
    """The newest of them, and the first day that they were looked for on: `since`, unless there may be more before it."""
    found: list[MetricPoint] = []
    # The totals count what the points stand for. Where only a share is sent, days that seem to hold enough may not.
    for enough in (LATEST_POINTS, None):
        there, reach = _where_they_are(since, one, outcome or "points", enough)
        found = [MetricPoint(id=str(id_), at=at, subject=subject, outcome=ended, value=value, stands_for=stands_for,
                             labels=labels or {}, why=why, detail=detail)
                 for id_, at, subject, ended, value, stands_for, labels, why, detail
                 in db.execute_sql(_POINTS_SQL, {**there, "outcome": outcome})]
        if len(found) == LATEST_POINTS:
            return found, since
        if reach == since:
            break
    return found, reach


def _reasons(since: date, one: tuple[str, str]) -> tuple[list[MetricReason], date]:
    """Why they were refused or failed, and the first day that this is of."""
    there, reach = _where_they_are(since, one, "refused + failed")
    reasons = [MetricReason(outcome=ended, why=why, points=int(n), last_at=last_at)
               for ended, why, n, last_at in db.execute_sql(_REASONS_SQL, there)]
    return reasons, reach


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
        found.reasons, found.reasons_since = _reasons(days[0], one)
        found.points, found.points_since = _latest(days[0], one, outcome)
    return found
