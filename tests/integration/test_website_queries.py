"""services/website_service.py against Postgres, on the tables as the backend's migrations make them."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from db.base import db
from services.website_service import STEPS, build_website
from tests.metric_tables import NAMES
from tests.schema import without

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 28, 18, 30, tzinfo=timezone.utc)


def day(days_ago, metric, subject, ok=1, service="backend"):
    db.execute_sql("INSERT INTO ops.metric_days VALUES (%s, %s, %s, %s, %s, %s, 0, 0, 0, 0, NULL, '{}')",
                   ((NOW - timedelta(days=days_ago)).date(), service, metric, subject, ok, ok))


def point(days_ago, metric, subject, value=None, stands_for=1, **labels):
    at = NOW - timedelta(days=days_ago)
    db.execute_sql("INSERT INTO ops.metric_points (day, id, at, service, metric, subject, outcome, value, labels, stands_for) "
                   "VALUES (%s, %s, %s, 'backend', %s, %s, 'ok', %s, %s, %s)",
                   (at.date(), str(uuid.uuid4()), at, metric, subject, value, json.dumps(labels), stands_for))


def pairs(counts):
    return [(c.name, c.count) for c in counts]


def test_people_and_pages_by_day_and_where_they_came_from(metric_tables):
    day(0, "visitor.seen", "google phone", 3)
    day(0, "visitor.seen", "ai chat phone", 1)
    day(1, "visitor.seen", "google computer", 2)
    day(0, "page.view", "/", 5)
    day(1, "page.view", "/week?demo", 9)
    day(1, "page.view", "/", 1)
    day(0, "person.seen", "user", 2)
    day(0, "person.seen", "guest", 1)
    day(40, "visitor.seen", "bing computer", 7)
    day(0, "page.view", "/", 100, service="another")

    found = build_website("30d", NOW)
    assert len(found.days) == 30 and [d.model_dump(exclude={"day"}) for d in found.days[-2:]] == [
        {"visitors": 2, "views": 10, "users": 0, "guests": 0}, {"visitors": 4, "views": 5, "users": 2, "guests": 1}]
    assert pairs(found.sources) == [("google", 5), ("ai chat", 1)] and pairs(found.devices) == [("phone", 4), ("computer", 2)]
    assert [(p.page, p.views) for p in found.pages] == [("/week?demo", 9), ("/", 6)]
    assert ("bing", 7) in pairs(build_website("90d", NOW).sources)


def test_speed_is_what_three_in_four_were_under(metric_tables):
    for value in (2440, 2100, 2499, 8600):                      # to the millisecond: 2,500 is where good ends
        point(0, "page.speed", "lcp phone", value, page="/")
    for value in (900, 1000, 1100, 1200):
        point(1, "page.speed", "lcp computer", value, page="/week")
    for page, value, device in (("/", 0, "phone"), ("/", 0.097, "phone"), ("/week", 0.3, "computer")):
        point(0, "page.shift", page, value, device=device)
    point(0, "page.speed", "ttfb phone", 90, page="/")
    day(0, "page.view", "/", 8)
    found = build_website("7d", NOW)
    vitals = {v.vital: v for v in found.vitals}
    assert list(vitals) == ["ttfb", "fcp", "lcp", "inp", "cls"]
    lcp, cls = vitals["lcp"], vitals["cls"]
    assert (lcp.measured, lcp.p75, lcp.phone, lcp.tablet, lcp.computer) == (8, 2440, 2499, None, 1100)
    assert (cls.measured, cls.p75, cls.phone, cls.tablet, cls.computer) == (3, 0.3, 0.097, None, 0.3)
    assert (vitals["inp"].measured, vitals["inp"].p75) == (0, None)
    assert (found.pages[0].lcp, found.pages[0].cls) == (2499, 0.097)


def test_countries_and_speeds_reach_back_only_as_far_as_the_points(metric_tables):
    point(0, "visitor.seen", "google phone", country="US")
    point(1, "visitor.seen", "direct phone", country="CA", stands_for=3)
    point(1, "visitor.seen", "direct phone")
    point(29, "visitor.seen", "direct phone", country="US")
    point(31, "visitor.seen", "direct phone", country="US")
    point(-1, "visitor.seen", "direct phone", country="MX")     # midnight went by while the page was read
    for value in (1000, 2000, 3000, 4000, 5000):
        point(2, "page.speed", "lcp phone", value, page="/")
    for days_ago in (31, -1):
        point(days_ago, "page.speed", "lcp phone", 9000, page="/")
    day(2, "page.view", "/", 5)

    found = build_website("90d", NOW)
    assert (found.until - found.points_since).days == 29
    assert pairs(found.countries) == [("CA", 3), ("US", 2), ("", 1)]
    assert found.pages[0].lcp == next(v.p75 for v in found.vitals if v.vital == "lcp") == 4000
    assert build_website("7d", NOW).points_since == build_website("7d", NOW).since


def test_a_word_for_many_sites_has_their_names_under_it(metric_tables):
    day(0, "visitor.seen", "another site phone", 4)
    day(1, "visitor.seen", "another site computer", 2)
    day(1, "visitor.seen", "another search computer", 1)
    day(0, "visitor.seen", "google phone", 9)
    point(0, "visitor.seen", "another site phone", site="someblog.com", stands_for=2)
    point(0, "visitor.seen", "another site phone", site="a-forum.org")
    point(0, "visitor.seen", "another site phone")              # its name was none that a site can have
    point(1, "visitor.seen", "another site computer", site="someblog.com", country="US")
    point(1, "visitor.seen", "another search computer", site="so.com", country="US")
    point(31, "visitor.seen", "another site phone", site="long-ago.com")
    point(0, "visitor.seen", "google phone", stands_for=9)

    found = build_website("90d", NOW)
    assert [(s.name, s.count, pairs(s.sites)) for s in found.sources] == [
        ("google", 9, []), ("another site", 6, [("someblog.com", 3), ("a-forum.org", 1)]), ("another search", 1, [("so.com", 1)])]
    assert pairs(found.countries) == [("", 13), ("US", 2)]

    for n in range(25):
        point(0, "visitor.seen", "another site phone", site=f"site-{n:02}.com")
    names = pairs(next(s for s in build_website("7d", NOW).sources if s.name == "another site").sites)
    assert len(names) == 20 and names[:3] == [("someblog.com", 3), ("a-forum.org", 1), ("site-00.com", 1)]


def test_steps_come_in_their_order_and_desks_by_use(metric_tables):
    day(0, "signup.step", "added a team", 2)
    day(1, "signup.step", "opened a league as a guest", 9)
    day(0, "signup.step", "a step that is new", 1)
    day(0, "desk.used", "week", 4)
    day(0, "desk.used", "week guest", 2)
    day(0, "desk.used", "home guest", 7)
    found = build_website("7d", NOW)
    assert pairs(found.steps) == [(step, {"added a team": 2, "opened a league as a guest": 9}.get(step, 0)) for step in STEPS] + [
        ("a step that is new", 1)]
    assert [(d.desk, d.users, d.guests) for d in found.desks] == [("home", 0, 7), ("week", 4, 2)]


def test_before_the_backend_has_made_the_tables(integration_db):
    with without(*NAMES):
        assert build_website("7d", NOW).available is False
