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
from tests.metric_tables import drop_metric_tables
from services.metrics_service import _CLOSED_ALERTS_SQL, build_metric, build_overview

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
    db.execute_sql("INSERT INTO ops.alerts (key, service, metric, subject, level, title, what_to_do, opened_at, last_at, failures, closed_at, closed_by) "
                   "VALUES (%s, 'backend', %s, '', 'critical', %s, 'Look', %s, %s, 3, %s, %s)",
                   (key, metric, key, NOW - timedelta(days=opened), NOW - timedelta(days=opened),
                    None if closed is None else NOW - timedelta(days=closed), None if closed is None else "well"))


def test_a_metric_s_window_adds_up_its_subjects_and_shows_every_day(metric_tables):
    declare(rules=[RULE])
    day(0, "manual", ok=3, failed=1, buckets={"b72": 3}, longest=530)
    day(0, "auto", ok=10, buckets={"b80": 9, "b96": 1}, longest=4100)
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
    day(1, "manual", ok=1, refused=2, failed=1, buckets={"b72": 1}, longest=515)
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


def test_before_the_backend_has_made_the_tables(integration_db):
    drop_metric_tables()
    assert build_overview("7d", NOW).available is False
    assert build_metric("backend", "espn.move", "7d", None, NOW).available is False
