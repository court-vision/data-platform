"""
services/metrics_service.py against Postgres: counts by day and by subject, percentiles, reasons, and which alerts show.

The tables (tests/metric_tables.py) have the columns that the backend's migration 0089 gives them (the backend owns the schema,
and only the metrics proxy writes them; this suite only reads).
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from db.base import db
from tests.metric_tables import drop_metric_tables, keep
from services.metrics_service import _CLOSED_ALERTS_SQL, build_hardware, build_metric, build_now, build_overview

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 25, 18, 30, tzinfo=timezone.utc)
RULE = {"kind": "in_a_row", "count": 3, "across": "team", "level": "critical", "title": "ESPN isn't taking our moves",
        "do": "Check one move by hand."}


def declare(name="espn.move", service="backend", *, rules=(), gone_at=None):
    db.execute_sql("INSERT INTO ops.metrics (service, name, about, subject, unit, rules, gone_at) VALUES (%s, %s, 'A move', 'source', 'ms', %s, %s)",
                   (service, name, json.dumps(list(rules)), gone_at))


def day(days_ago, subject, *, ok=0, refused=0, failed=0, buckets=None, longest=None, name="espn.move"):
    buckets = buckets or {}
    db.execute_sql("INSERT INTO ops.metric_days VALUES (%s, 'backend', %s, %s, %s, %s, %s, %s, %s, 0, %s, %s)",
                   ((NOW - timedelta(days=days_ago)).date(), name, subject, ok + refused + failed, ok, refused, failed,
                    sum(buckets.values()), longest, json.dumps(buckets)))


def point(hours_ago, outcome="ok", *, subject="manual", why=None, value=None, labels=None, stands_for=1):
    at = NOW - timedelta(hours=hours_ago)
    db.execute_sql("INSERT INTO ops.metric_points (day, id, at, service, metric, subject, outcome, value, labels, why, stands_for) "
                   "VALUES (%s, %s, %s, 'backend', 'espn.move', %s, %s, %s, %s, %s, %s)",
                   (at.date(), str(uuid.uuid4()), at, subject, outcome, value, json.dumps(labels) if labels else None, why, stands_for))


def alert(key, *, opened, closed=None, metric="espn.move"):
    # Here a key is also the title that a test finds it by. The proxy's are as in the test of the kinds below
    db.execute_sql("INSERT INTO ops.alerts (key, service, metric, subject, level, title, what_to_do, opened_at, last_at, failures, closed_at, closed_by) "
                   "VALUES (%s, 'backend', %s, '', 'critical', %s, 'Look', %s, %s, 3, %s, %s)",
                   (key, metric, key, NOW - timedelta(days=opened), NOW - timedelta(days=opened),
                    None if closed is None else NOW - timedelta(days=closed), None if closed is None else "well"))


def test_a_metric_s_window_adds_up_its_subjects_and_shows_every_day(metric_tables):
    declare(rules=[RULE])
    day(0, "manual", ok=3, failed=1, buckets={"b72": 3}, longest=530)
    day(0, "auto", ok=10, buckets={"b80": 8, "b96": 2}, longest=4100)
    day(2, "auto", refused=2)
    day(40, "auto", ok=500)                                      # before the window

    found = build_overview("30d", NOW)
    moves, = found.metrics
    assert (moves.ok, moves.refused, moves.failed) == (13, 2, 1)
    assert len(moves.days) == 30 and moves.days[-1].day == NOW.date()
    assert [(d.ok, d.refused, d.failed) for d in moves.days[-3:]] == [(0, 2, 0), (0, 0, 0), (13, 0, 1)]
    assert moves.p50 == pytest.approx(1069, rel=0.01) and moves.longest == 4100 and moves.p95 == 4100    # never past the longest
    assert moves.rules[0].across == "team" and moves.last_day == NOW.date()
    assert build_overview("90d", NOW).metrics[0].ok == 513


def test_a_metric_that_never_fired_and_one_that_is_gone_are_listed_too(metric_tables):
    declare("a.gone", gone_at=NOW)
    declare("z.new")
    day(100, "", ok=4, name="a.gone")
    new, gone = build_overview("7d", NOW).metrics
    assert (new.name, new.last_day, new.p50, new.ok) == ("z.new", None, None, 0)
    assert (gone.name, gone.last_day, gone.gone_at) == ("a.gone", (NOW - timedelta(days=100)).date(), NOW)


def test_open_alerts_come_first_and_old_closed_ones_drop_out(metric_tables):
    alert("closed lately", opened=3, closed=2)
    alert("open since long", opened=60)
    alert("closed long ago", opened=60, closed=59)
    alert("another's", opened=1, metric="job.run")
    assert [a.title for a in build_overview("30d", NOW).alerts] == ["another's", "open since long", "closed lately"]
    declare()
    assert [a.title for a in build_metric("backend", "espn.move", "30d", None, NOW).alerts] == ["open since long", "closed lately"]


def test_the_new_kinds_of_rule_and_what_kind_an_alert_is_of(metric_tables):
    often = {"kind": "often", "count": 10, "of": 50, "level": "warning", "title": "Moves often fail", "do": "Look."}
    # The proxy keeps with a rule about silence when that began to count, which is nobody else's
    silent = {"kind": "silent", "count": 1, "hours": 26, "level": "warning", "title": "No moves", "do": "Look.", "since": "2026-12-24T09:00:00Z"}
    over = {"kind": "over", "count": 5, "of": 10, "limit": 2000, "level": "warning", "title": "Slow", "do": "Look."}
    declare(rules=[RULE, often, silent, over])
    rules = build_metric("backend", "espn.move", "30d", None, NOW).metric.rules
    assert [(r.kind, r.count, r.of, r.limit, r.hours) for r in rules] == [
        ("in_a_row", 3, None, None, None), ("often", 10, 50, None, None), ("silent", 1, None, None, 26), ("over", 5, 10, 2000, None)]

    alert("backend espn.move often:10/50:\"\":warning \"manual\"", opened=1)
    alert("backend espn.move silent:26h:\"\":warning \"\"", opened=2)
    alert("backend espn.move in_a_row:3:\"team\":critical \"auto\"", opened=3)
    assert [a.kind for a in build_overview("30d", NOW).alerts] == ["often", "silent", "in_a_row"]


def test_every_open_alert_shows_however_many_there_are(metric_tables, monkeypatch):
    monkeypatch.setattr("services.metrics_service._CLOSED_ALERTS_SQL", _CLOSED_ALERTS_SQL.replace("LIMIT 100", "LIMIT 1"))
    for day in range(1, 4):
        alert(f"open {day}", opened=day)
        alert(f"closed {day}", opened=9, closed=day)
    found = build_overview("30d", NOW)
    assert [a.title for a in found.alerts] == ["open 1", "open 2", "open 3", "closed 1"]
    assert found.closed_alerts == 3


def test_a_window_starts_at_midnight_in_utc_whatever_the_database_s_zone(metric_tables):
    alert("just inside", opened=9, closed=6 + (NOW.hour - 1) / 24)
    db.execute_sql("SET TIME ZONE 'America/New_York'")
    try:
        assert [a.title for a in build_overview("7d", NOW).alerts] == ["just inside"]
    finally:
        db.execute_sql("RESET TIME ZONE")



def test_one_metric_by_subject_with_its_reasons_and_latest_points(metric_tables):
    declare()
    declare("job.run")
    day(0, "auto", ok=20, buckets={"b80": 20}, longest=1100)
    day(1, "manual", ok=1, buckets={"b72": 1}, longest=515)
    day(0, "manual", refused=2, failed=1)
    day(0, "manual", ok=99, name="job.run")
    point(1, value=1090, subject="auto", labels={"team": "25"})
    point(2, "refused", why="TRAN_ROSTER_FULL", stands_for=2)
    point(3, "failed", why="no usable answer")

    found = build_metric("backend", "espn.move", "30d", None, NOW)
    assert [(s.subject, s.ok, s.refused, s.failed) for s in found.subjects] == [("manual", 1, 2, 1), ("auto", 20, 0, 0)]
    assert found.subjects[1].p50 == pytest.approx(1069, rel=0.01) and found.metric.ok == 21
    assert [(r.outcome, r.why, r.points) for r in found.reasons] == [("refused", "TRAN_ROSTER_FULL", 2), ("failed", "no usable answer", 1)]
    assert [(p.outcome, p.value) for p in found.points] == [("ok", 1090), ("refused", None), ("failed", None)]
    assert found.points[0].labels == {"team": "25"} and found.points[1].labels == {}

    assert [p.outcome for p in build_metric("backend", "espn.move", "30d", "failed", NOW).points] == ["failed"]
    assert build_metric("backend", "nope", "30d", None, NOW).metric is None


def test_only_the_newest_days_are_read_when_there_are_too_many_points(metric_tables, monkeypatch):
    declare()
    for days_ago in range(5):
        day(days_ago, "manual", ok=9, failed=1)
        day(days_ago, "auto", ok=1000)                      # it went well: none of these are read to find what didn't
        point(24 * days_ago, "failed", why=f"{days_ago} days ago")
    monkeypatch.setattr("services.metrics_service.READ_AT_MOST", 25)

    found = build_metric("backend", "espn.move", "30d", "failed", NOW)
    assert [r.why for r in found.reasons] == ["0 days ago", "1 days ago"]
    assert [p.why for p in found.points] == ["0 days ago", "1 days ago"]
    assert found.reasons_since == found.points_since == (NOW - timedelta(days=1)).date()

    monkeypatch.setattr("services.metrics_service.READ_AT_MOST", 1)
    found = build_metric("backend", "espn.move", "30d", None, NOW)
    assert [r.why for r in found.reasons] == ["0 days ago"]          # the newest day always counts
    monkeypatch.setattr("services.metrics_service.READ_AT_MOST", 10**6)
    found = build_metric("backend", "espn.move", "30d", "failed", NOW)
    assert len(found.reasons) == len(found.points) == 5 and found.reasons_since == found.points_since == found.since


def test_a_busy_subject_that_failed_once_is_read_on_that_day_alone(metric_tables):
    declare()
    for days_ago in range(3):
        day(days_ago, "manual", ok=9, failed=1)
        point(24 * days_ago, "failed", why="full")
        day(days_ago, "auto", ok=1000, failed=int(days_ago == 1))
        point(24 * days_ago, "failed", subject="auto", why=f"{days_ago} days ago")      # the totals know of the middle one only
    found = build_metric("backend", "espn.move", "7d", "failed", NOW)
    assert {r.why: r.points for r in found.reasons} == {"full": 3, "1 days ago": 1}
    assert [p.subject for p in found.points].count("auto") == 1


def test_points_that_stand_for_many_dont_end_the_search_for_the_newest(metric_tables):
    """A day's totals count what its points stand for: the ten of today seem to be the hundred that the page shows."""
    declare()
    for days_ago in (0, 1):
        day(days_ago, "manual", ok=100)
        for minute in range(10):
            point(24 * days_ago + minute / 60, stands_for=10)
    found = build_metric("backend", "espn.move", "30d", None, NOW)
    assert len(found.points) == 20 and found.points_since == found.since


def test_before_the_backend_has_made_the_tables(integration_db):
    drop_metric_tables()
    assert build_overview("7d", NOW).available is False
    assert build_metric("backend", "espn.move", "7d", None, NOW).available is False
    assert build_hardware("24h", NOW).available is False


def lately(minutes_ago, metric, outcome="ok", *, service="backend", **more):
    keep([{"id": str(uuid.uuid4()), "at": (NOW - timedelta(minutes=minutes_ago)).isoformat(), "metric": metric, "outcome": outcome,
           **more}], service)


def test_the_last_24_hours_of_every_metric_hour_by_hour(metric_tables):
    declare("api.request")
    declare("engine.build", "features")
    declare("quiet.one", "sqlmate")
    declare("no.longer", gone_at=NOW)
    for minutes_ago, ms, outcome in ((0, 10, "ok"), (59, 20, "ok"), (61, 30, "refused"), (24 * 60 - 1, 940, "failed")):
        lately(minutes_ago, "api.request", outcome, value=ms, subject="GET /v1/rankings")
    lately(24 * 60, "api.request", "failed", value=9999)            # just before the first hour
    lately(-1, "api.request", "failed", value=9999)                 # after the last
    lately(5, "engine.build", service="features")
    lately(5, "no.longer")

    found = build_now(NOW)
    assert (found.since, found.until) == (NOW - timedelta(days=1), NOW)
    assert found.services == ["backend", "features", "sqlmate"]
    requests, build = found.metrics
    assert (requests.service, requests.name, requests.unit, requests.last_at) == ("backend", "api.request", "ms", NOW)
    assert (requests.ok, requests.refused, requests.failed) == (2, 1, 1)
    assert requests.hours == [1, *[0] * 21, 1, 2] and requests.failed_hours == [1, *[0] * 23]
    assert (requests.p50, requests.longest) == (25, 940) and requests.p95 == pytest.approx(803.5)
    assert (build.name, build.p50, build.hours[-1]) == ("engine.build", None, 1)


def test_a_point_that_stands_for_many_counts_as_many(metric_tables):
    declare()
    point(1, stands_for=20)
    assert build_now(NOW).metrics[0].ok == 20 and build_now(NOW).metrics[0].hours[-2:] == [20, 0]


def test_a_service_nobody_asked_lately_is_unknown_not_down(metric_tables):
    def said(minutes_ago, service, outcome="ok", **more):
        lately(minutes_ago, "service.up", outcome, service="watcher", subject=service, **more)

    said(12, "clock", "failed", why="answered 503")
    said(2, "clock", value=4.5)
    said(20, "flows")
    said(9, "flows", "failed", why="no answer in time")
    said(26, "restate", "failed", why="no answer in time")
    lately(1, "health", service="data-platform", subject="database", value=1.5)
    lately(1, "health", "failed", service="data-platform", subject="private_server")
    lately(1, "service.up", service="backend", subject="impostor")

    assert [(up.service, up.state, up.ms, up.why) for up in build_now(NOW).up] == [
        ("clock", "up", 4.5, None), ("flows", "down", None, "no answer in time"), ("postgres", "up", 1.5, None),
        ("restate", "unknown", None, "no answer in time")]


def test_only_the_open_alerts_come_with_the_last_24_hours(metric_tables):
    alert("open since long", opened=60)
    alert("closed an hour ago", opened=1, closed=1 / 24)
    assert [a.title for a in build_now(NOW).alerts] == ["open since long"]


def takes(minutes_ago, memory, cpu=None, *, service="backend", kind="service"):
    lately(minutes_ago, f"{kind}.memory", service=service, value=memory)
    if cpu is not None:
        lately(minutes_ago, f"{kind}.cpu", service=service, value=cpu)


def declare_hardware():
    for service, kind in (("backend", "service"), ("features", "service"), ("data-platform", "service"), ("data-platform", "database")):
        declare(f"{kind}.memory", service)
        declare(f"{kind}.cpu", service)


def test_what_all_services_took_counts_each_once_however_often_it_spoke(metric_tables):
    declare_hardware()
    for minutes_ago, memory, cpu in ((1, 400, 2), (6, 500, 3), (14, 600, 4)):
        takes(minutes_ago, memory, cpu)
    takes(3, 100, 10, service="features")
    takes(3, 360, 5, service="data-platform")
    takes(3, 700, 20, service="data-platform", kind="database")     # Postgres, which data-platform speaks for
    takes(16, 90, service="features")                               # the quarter before: only one, and no word of its processor
    lately(3, "api.request", value=9999)
    lately(50, "service.cpu", value=7)                              # its memory couldn't be read
    takes(24 * 60, 9999)                                            # just before the window
    takes(-1, 9999)                                                 # after it

    found = build_hardware("24h", NOW)
    assert (len(found.slices), found.slice_seconds) == (96, 900)
    half, _, before, last = found.slices[-4:]
    assert (last.at, last.memory, last.cpu, last.services) == (NOW - timedelta(minutes=15), 500 + 100 + 360 + 700, 3 + 10 + 5 + 20, 4)
    assert (before.memory, before.cpu, before.services) == (90, None, 1)
    assert (half.memory, half.cpu, half.services) == (None, 7, 1)
    assert all((s.memory, s.cpu, s.services) == (None, None, 0) for s in (*found.slices[:-4], found.slices[-3]))


def test_a_reading_on_the_edge_of_two_quarters_counts_once_in_the_one_it_ends(metric_tables):
    declare_hardware()
    takes(0, 100)
    takes(15, 200)
    takes(30, 300)
    takes(24 * 60 - 15, 400)                                        # the end of the first quarter
    takes(24 * 60, 9999)                                            # its start, which is the end of one before the window

    found = build_hardware("24h", NOW)
    assert [s.memory for s in found.slices if s.memory is not None] == [400, 300, 200, 100]
    assert [found.slices[nth].memory for nth in (0, -3, -2, -1)] == [400, 300, 200, 100]


def test_more_than_a_day_is_added_up_from_the_daily_totals(metric_tables):
    declare_hardware()
    takes(10, 400, 2)
    takes(20, 600, 4)
    takes(10, 100, service="features")
    takes(2 * 24 * 60, 300, 1)
    takes(8 * 24 * 60, 9999)                                        # before the week
    db.execute_sql("DELETE FROM ops.metric_points")

    found = build_hardware("7d", NOW)
    assert (len(found.slices), found.slice_seconds) == (7, 86_400)
    assert found.slices[-1].at == datetime(2026, 12, 25, tzinfo=timezone.utc)
    assert [(s.memory, s.cpu, s.services) for s in found.slices[-3:]] == [(300, 1, 1), (None, None, 0), (600, 3, 2)]
    assert len(build_hardware("90d", NOW).slices) == 90
