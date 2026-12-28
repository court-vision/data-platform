"""
The Website page's numbers, read from what the backend measures: visits and page speed (its services/page_metrics.py), the
steps to a first move (signup_steps.py), and who used the app and which desks (request_metrics.py).

They come from the metrics' daily totals, which are kept for good and know a point's subject but not its labels. A page's own
LCP and the countries are labels, so those two are read from the points, which the proxy keeps for 30 days.

Blocking: call it through `run_in_db_thread`.
"""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta
from typing import Mapping, Optional, get_args

from db.base import db
from schemas.metrics import MetricsWindow
from schemas.website import Vital, WebsiteCount, WebsiteDay, WebsiteDesk, WebsiteOverview, WebsitePage, WebsiteVital
from services.metrics_service import metrics_available, percentile, snapshot, window_days

POINTS_KEPT = 30        # days
JUDGED_AT = 0.75        # web vitals are judged by what three in four visits were at or under
# As the backend's services/signup_steps.py names them, in the order that they come
STEPS = ("opened a league as a guest", "signed in from being a guest", "made an account", "added a team", "connected ESPN",
         "sent a move")
COUNTED = ("page.view", "visitor.seen", "person.seen", "desk.used", "signup.step")
TIMED = ("page.speed", "page.shift")

_COUNTS_SQL = """
SELECT metric, subject, day, ok FROM ops.metric_days
WHERE day >= %s AND day <= %s AND service = 'backend' AND metric = ANY(%s)
"""

_BUCKETS_SQL = """
SELECT d.metric, d.subject, b.key, sum(b.value::bigint)
FROM ops.metric_days d CROSS JOIN LATERAL jsonb_each_text(d.buckets) b
WHERE d.day >= %s AND d.day <= %s AND d.service = 'backend' AND d.metric = ANY(%s)
GROUP BY 1, 2, 3
"""

_COUNTRIES_SQL = """
SELECT coalesce(labels ->> 'country', ''), sum(stands_for) FROM ops.metric_points
WHERE day >= %s AND service = 'backend' AND metric = 'visitor.seen'
GROUP BY 1
"""

_PAGE_LCP_SQL = f"""
SELECT labels ->> 'page', percentile_cont({JUDGED_AT}) WITHIN GROUP (ORDER BY value) FROM ops.metric_points
WHERE day >= %s AND service = 'backend' AND metric = 'page.speed' AND subject LIKE 'lcp %%'
GROUP BY 1
"""


def _most(counts: Mapping[str, int]) -> list[WebsiteCount]:
    return [WebsiteCount(name=name, count=n) for name, n in sorted(counts.items(), key=lambda c: (-c[1], c[0]))]


def _vitals(sizes: Mapping[tuple[str, str], Counter]) -> list[WebsiteVital]:
    parts: dict[str, dict[str, Counter]] = {vital: {} for vital in get_args(Vital)}
    for (metric, subject), buckets in sizes.items():
        # "lcp phone"; how far a page jumped is counted by the page, and not by the device
        vital, _, of = subject.partition(" ") if metric == "page.speed" else ("cls", "", subject)
        parts[vital][of] = buckets
    found = []
    for vital, apart in parts.items():
        every = sum(apart.values(), Counter())
        by_device = {} if vital == "cls" else {device: percentile(buckets, JUDGED_AT) for device, buckets in apart.items()}
        found.append(WebsiteVital(vital=vital, measured=sum(every.values()), p75=percentile(every, JUDGED_AT), **by_device))
    return found


def build_website(window: MetricsWindow, now: Optional[datetime] = None) -> WebsiteOverview:
    """Everything the page shows, over the window."""
    days = window_days(window, now)
    points_since = max(days[0], days[-1] - timedelta(days=POINTS_KEPT - 1))
    found = WebsiteOverview(window=window, since=days[0], until=days[-1], points_since=points_since, available=metrics_available())
    if not found.available:
        return found

    with snapshot():
        counts = db.execute_sql(_COUNTS_SQL, (days[0], days[-1], list(COUNTED))).fetchall()
        buckets = db.execute_sql(_BUCKETS_SQL, (days[0], days[-1], list(TIMED))).fetchall()
        found.countries = _most({country: int(n) for country, n in db.execute_sql(_COUNTRIES_SQL, (points_since,))})
        lcp = dict(db.execute_sql(_PAGE_LCP_SQL, (points_since,)).fetchall())

    by_day: Counter[tuple[str, date]] = Counter()
    by_subject: dict[str, Counter[str]] = {metric: Counter() for metric in COUNTED}
    for metric, subject, day, ok in counts:
        by_day[metric, day] += ok
        by_subject[metric][subject] += ok
        if metric == "person.seen":
            by_day[subject, day] += ok
    sizes: dict[tuple[str, str], Counter] = {}
    for metric, subject, key, n in buckets:
        sizes.setdefault((metric, subject), Counter())[key] += int(n)

    found.days = [WebsiteDay(day=day, visitors=by_day["visitor.seen", day], views=by_day["page.view", day],
                             users=by_day["user", day], guests=by_day["guest", day]) for day in days]
    found.pages = [WebsitePage(page=line.name, views=line.count, lcp=lcp.get(line.name),
                               cls=percentile(sizes.get(("page.shift", line.name), {}), JUDGED_AT))
                   for line in _most(by_subject["page.view"])]
    sources, devices = Counter(), Counter()
    for subject, n in by_subject["visitor.seen"].items():
        source, _, device = subject.rpartition(" ")
        sources[source] += n
        devices[device] += n
    found.sources, found.devices = _most(sources), _most(devices)
    found.vitals = _vitals(sizes)
    steps = by_subject["signup.step"]
    found.steps = [WebsiteCount(name=step, count=steps[step]) for step in (*STEPS, *sorted(steps.keys() - set(STEPS)))]
    used = by_subject["desk.used"]              # "week", and "week guest" for a guest's
    found.desks = sorted((WebsiteDesk(desk=desk, users=used[desk], guests=used[f"{desk} guest"])
                          for desk in {subject.removesuffix(" guest") for subject in used}),
                         key=lambda d: (-(d.users + d.guests), d.desk))
    return found
