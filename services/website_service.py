"""
The Website page's numbers, read from what the backend measures: visits and page speed (its services/page_metrics.py), the
steps to a first move (signup_steps.py), and who used the app and which desks (request_metrics.py).

How many comes from the metrics' daily totals, which are kept for good. How fast, which country and a site's own name come
from the points themselves, which the proxy keeps for 30 days: a total knows a time only to within a tenth, too rough beside
the limits that web vitals are judged by, and it doesn't know the labels.

Blocking: call it through `run_in_db_thread`.
"""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta
from typing import Mapping, Optional, get_args

from db.base import db
from schemas.metrics import MetricsWindow
from schemas.website import Vital, WebsiteCount, WebsiteDay, WebsiteDesk, WebsiteOverview, WebsitePage, WebsiteSource, WebsiteVital
from services.metric_reads import snapshot
from services.metrics_service import metrics_available, window_days

POINTS_KEPT = 30        # days
SITES_NAMED = 20        # under each word that stands for many
JUDGED_AT = 0.75        # web vitals are judged by what three in four visits were at or under
# As the backend's services/signup_steps.py names them, in the order that they come
STEPS = ("opened a league as a guest", "signed in from being a guest", "made an account", "added a team", "connected ESPN",
         "sent a move")
COUNTED = ("page.view", "visitor.seen", "person.seen", "desk.used", "signup.step")
TIMED = ("page.speed", "page.shift")
DEVICES = ("phone", "tablet", "computer")

_COUNTS_SQL = """
SELECT metric, subject, day, ok FROM ops.metric_days
WHERE day >= %s AND day <= %s AND service = 'backend' AND metric = ANY(%s)
"""

# By country, and by the site's own name under its word (the subject, "another site phone", without the device)
_VISITORS_SQL = """
SELECT country, source, site, sum(stands_for)
FROM (SELECT coalesce(labels ->> 'country', '') AS country, regexp_replace(subject, ' [^ ]*$', '') AS source,
             labels ->> 'site' AS site, stands_for
      FROM ops.metric_points
      WHERE day >= %s AND day <= %s AND service = 'backend' AND metric = 'visitor.seen') seen
GROUP BY GROUPING SETS ((country), (source, site))
"""

# Each vital for everybody, by device and by page. A time's subject is "lcp phone", with the page beside it; how far a page
# jumped has the page as its subject, with the device beside it.
_SPEEDS_SQL = f"""
SELECT vital, device, page, sum(stands_for), percentile_disc({JUDGED_AT}) WITHIN GROUP (ORDER BY value)
FROM (SELECT CASE metric WHEN 'page.shift' THEN 'cls' ELSE split_part(subject, ' ', 1) END AS vital,
             coalesce(labels ->> 'device', split_part(subject, ' ', 2)) AS device,
             coalesce(labels ->> 'page', subject) AS page, value, stands_for
      FROM ops.metric_points
      WHERE day >= %s AND day <= %s AND service = 'backend' AND metric = ANY(%s)) measured
GROUP BY GROUPING SETS ((vital), (vital, device), (vital, page))
"""


def _most(counts: Mapping[str, int]) -> list[WebsiteCount]:
    return [WebsiteCount(name=name, count=n) for name, n in sorted(counts.items(), key=lambda c: (-c[1], c[0]))]


def build_website(window: MetricsWindow, now: Optional[datetime] = None) -> WebsiteOverview:
    """Everything the page shows, over the window."""
    days = window_days(window, now)
    points_since = max(days[0], days[-1] - timedelta(days=POINTS_KEPT - 1))
    found = WebsiteOverview(window=window, since=days[0], until=days[-1], points_since=points_since, available=metrics_available())
    if not found.available:
        return found

    with snapshot():
        counts = db.execute_sql(_COUNTS_SQL, (days[0], days[-1], list(COUNTED))).fetchall()
        visitors = db.execute_sql(_VISITORS_SQL, (points_since, days[-1])).fetchall()
        speeds = db.execute_sql(_SPEEDS_SQL, (points_since, days[-1], list(TIMED))).fetchall()

    by_day: Counter[tuple[str, date]] = Counter()
    by_subject: dict[str, Counter[str]] = {metric: Counter() for metric in COUNTED}
    for metric, subject, day, ok in counts:
        by_day[metric, day] += ok
        by_subject[metric][subject] += ok
        if metric == "person.seen":
            by_day[subject, day] += ok
    p75 = {(vital, device, page): value for vital, device, page, _, value in speeds}
    measured = {vital: int(n) for vital, device, page, n, _ in speeds if device is None and page is None}

    found.days = [WebsiteDay(day=day, visitors=by_day["visitor.seen", day], views=by_day["page.view", day],
                             users=by_day["user", day], guests=by_day["guest", day]) for day in days]
    found.pages = [WebsitePage(page=line.name, views=line.count, lcp=p75.get(("lcp", None, line.name)),
                               cls=p75.get(("cls", None, line.name))) for line in _most(by_subject["page.view"])]
    found.countries = _most({country: int(n) for country, _, _, n in visitors if country is not None})
    sites: dict[str, Counter[str]] = {}
    for _, source, site, n in visitors:
        if site:
            sites.setdefault(source, Counter())[site] += int(n)
    sources, devices = Counter(), Counter()
    for subject, n in by_subject["visitor.seen"].items():
        source, _, device = subject.rpartition(" ")
        sources[source] += n
        devices[device] += n
    found.sources = [WebsiteSource(**line.model_dump(), sites=_most(sites.get(line.name, {}))[:SITES_NAMED])
                     for line in _most(sources)]
    found.devices = _most(devices)
    found.vitals = [WebsiteVital(vital=vital, measured=measured.get(vital, 0), p75=p75.get((vital, None, None)),
                                 **{device: p75.get((vital, device, None)) for device in DEVICES}) for vital in get_args(Vital)]
    steps = by_subject["signup.step"]
    found.steps = [WebsiteCount(name=step, count=steps[step]) for step in (*STEPS, *sorted(steps.keys() - set(STEPS)))]
    used = by_subject["desk.used"]              # "week", and "week guest" for a guest's
    found.desks = sorted((WebsiteDesk(desk=desk, users=used[desk], guests=used[f"{desk} guest"])
                          for desk in {subject.removesuffix(" guest") for subject in used}),
                         key=lambda d: (-(d.users + d.guests), d.desk))
    return found
