"""
services/latency_service.py and services/question_service.py against Postgres: percentiles, means per request and the slices
of a route's series, from points shaped like the backend's (backend/services/request_metrics.py, browser_timings.py and
optimizer_client.py). The metrics proxy's tables are tests/metric_tables.py's.
"""

import uuid
from datetime import datetime, timedelta, timezone

import pytest

from db.base import db
from services import latency_service, metric_reads
from services.latency_service import build_overview, build_route
from services.metric_reads import TooSlowToReadError, snapshot
from services.question_service import build_questions
from tests.metric_tables import NAMES, keep
from tests.schema import without

pytestmark = pytest.mark.integration

NOW = datetime(2026, 10, 20, 18, 30, tzinfo=timezone.utc)
MATCHUP = "/v1/matchups/live/{team_id}"
RANKINGS = "/v1/rankings"


def _point(metric, minutes_ago, outcome, *, service="backend", **more):
    keep([{"id": str(uuid.uuid4()), "at": (NOW - timedelta(minutes=minutes_ago)).isoformat(), "metric": metric,
           "outcome": outcome, **more}], service)


@pytest.fixture
def timings(metric_tables):
    keys = iter(range(1, 10**6))

    def add(route, minutes_ago, duration, parts, *, status=200, calls=None, service="backend", trace_id=None,
            wire=None, connections=None, on_wire=None, browser=None, user=None):
        """`wire` is the phases (`network` in the point), None in a point that has none; `on_wire` is the point's `wire`,
        `browser` the page's timing of the request as (setup, transit, queued) ms."""
        key = f"{next(keys):016x}"
        said = {"parts": parts, "calls": calls or {}, "network": wire, "new_connections": None if wire is None else connections or {},
                "wire": on_wire, "trace_id": trace_id, "version": "abc123", "key": key}
        _point("api.request", minutes_ago, "failed" if status >= 500 else "refused" if status >= 400 else "ok", service=service,
               subject=f"GET {route}", value=duration, labels={"status": str(status), **({"user": str(user)} if user else {})},
               detail={name: value for name, value in said.items() if value is not None})
        if browser is not None:
            setup, transit, queued = browser
            _point("browser.trip", minutes_ago, "ok", value=transit, detail={"key": key, "setup": setup, "queued": queued})
        return key

    return add


def test_overview_ranks_routes_by_time_and_averages_their_parts(timings):
    for minutes_ago, espn in ((10, 300.0), (70, 500.0), (130, 900.0)):
        timings(MATCHUP, minutes_ago, espn + 100.0, {"espn": espn, "app": 100.0}, calls={"espn": 1})
    timings(MATCHUP, 20, 50.0, {"app": 50.0}, status=502)
    for minutes_ago in range(1, 11):
        timings(RANKINGS, minutes_ago, 10.0, {"postgres": 4.0, "app": 6.0}, calls={"postgres": 2})
    timings(RANKINGS, 60 * 25, 9999.0, {"app": 9999.0})  # outside the day
    timings(RANKINGS, -1, 9999.0, {"app": 9999.0})  # after the window's end
    timings(RANKINGS, 5, 9999.0, {"app": 9999.0}, service="data-platform")  # another service

    data = build_overview("24h", "backend", now=NOW)

    assert data.available is True
    assert [r.route for r in data.routes] == [MATCHUP, RANKINGS]
    matchup, rankings = data.routes
    assert (matchup.requests, matchup.errors, matchup.max_ms) == (4, 1, 1000.0)
    assert matchup.p50_ms == pytest.approx(500.0)  # between 400 and 600
    assert matchup.parts == {"espn": 425.0, "app": 87.5}
    assert sum(matchup.parts.values()) == pytest.approx(matchup.mean_ms)
    assert matchup.calls == {"espn": 0.75}
    assert (rankings.requests, rankings.p95_ms, rankings.calls) == (10, 10.0, {"postgres": 2.0})
    assert data.totals.requests == 14 and data.totals.errors == 1


def test_route_detail_has_every_slice_and_the_slowest_requests(timings):
    timings(MATCHUP, 10, 400.0, {"espn": 300.0, "app": 100.0}, trace_id="0af7651916cd43dd8448eb211c80319c")
    timings(MATCHUP, 15, 1200.0, {"espn": 1100.0, "wait": 50.0, "app": 50.0})
    timings(MATCHUP, 180, 200.0, {"espn": 150.0, "app": 50.0})
    timings(RANKINGS, 10, 5000.0, {"app": 5000.0})
    timings(MATCHUP, 0, 9000.0, {"app": 9000.0})  # at the window's end, so outside it

    data = build_route("GET", MATCHUP, "24h", "backend", now=NOW)

    assert data.route.requests == 3 and data.bin_seconds == 3600
    assert len(data.series) == 25
    busy = [s for s in data.series if s.requests]
    assert [s.requests for s in busy] == [1, 2]
    assert busy[-1].parts == {"espn": 700.0, "wait": 25.0, "app": 75.0}
    assert [r.duration_ms for r in data.slowest] == [1200.0, 400.0, 200.0]
    assert data.slowest[0].parts["wait"] == 50.0
    assert data.slowest[1].trace_id == "0af7651916cd43dd8448eb211c80319c"


def test_before_the_metrics_tables_the_page_is_told_it_is_unavailable(integration_db):
    with without(*NAMES):
        assert build_overview("24h", "backend", now=NOW).available is False
        assert build_route("GET", MATCHUP, "1h", "backend", now=NOW).route is None
        assert build_questions("24h", now=NOW).available is False


def test_a_routes_phases_on_the_wire_are_averaged_over_the_requests_that_recorded_them(timings):
    # A cold read, a warm one, one with no ESPN call, and one that recorded no phases.
    timings(MATCHUP, 10, 500.0, {"espn": 400.0, "app": 100.0}, calls={"espn": 1},
            wire={"espn.connect": 40.0, "espn.tls": 80.0, "espn.reply": 250.0, "espn.receive": 20.0,
                  "espn.other": 10.0},
            connections={"espn": 1})
    timings(MATCHUP, 20, 200.0, {"espn": 150.0, "app": 50.0}, calls={"espn": 1},
            wire={"espn.reply": 130.0, "espn.receive": 15.0, "espn.other": 5.0})
    timings(MATCHUP, 30, 30.0, {"app": 30.0}, wire={})
    timings(MATCHUP, 60 * 20, 900.0, {"espn": 800.0, "app": 100.0}, calls={"espn": 1})

    [matchup] = build_overview("24h", "backend", now=NOW).routes

    assert (matchup.requests, matchup.network_requests) == (4, 3)
    assert matchup.network == {"espn": {"connect": 13.3, "tls": 26.7, "reply": 126.7, "receive": 11.7,
                                        "other": 5.0}}
    assert matchup.new_connections == {"espn": pytest.approx(1 / 3)}
    assert matchup.open_ms == {"espn": 120.0}  # (40 + 80) ms over the one connection
    # The three requests' ESPN time, (400 + 150 + 0) / 3; the parts still count all four.
    assert sum(matchup.network["espn"].values()) == pytest.approx(183.3, abs=0.2)
    assert matchup.parts["espn"] == 337.5

    detail = build_route("GET", MATCHUP, "24h", "backend", now=NOW)
    assert detail.route.network == matchup.network
    assert [r.duration_ms for r in detail.slowest] == [900.0, 500.0, 200.0, 30.0]
    old, cold = detail.slowest[0], detail.slowest[1]
    assert old.network == {} and old.new_connections == {}
    assert cold.network == {"espn": {"connect": 40.0, "tls": 80.0, "reply": 250.0, "receive": 20.0, "other": 10.0}}
    assert cold.new_connections == {"espn": 1}


def test_a_timing_sent_again_the_next_day_counts_once(timings):
    key = timings(MATCHUP, 10, 100.0, {"app": 100.0}, browser=(30.0, 60.0, 2.0))
    _point("browser.trip", -60 * 8, "ok", value=60.0, detail={"key": key, "setup": 30.0, "queued": 2.0})

    [matchup] = build_overview("24h", "backend", now=NOW).routes
    assert (matchup.requests, matchup.browser_requests) == (1, 1)
    assert len(build_route("GET", MATCHUP, "24h", "backend", now=NOW).slowest) == 1


def test_a_busy_route_keeps_the_one_connection_it_opened(timings):
    # One cold read among 2,500 warm ones: per request that is 0.0004 connections and 0.05 ms of
    # Connect and TLS, which rounding per request would lose.
    timings(MATCHUP, 10, 500.0, {"espn": 400.0, "app": 100.0}, calls={"espn": 1},
            wire={"espn.connect": 100.0, "espn.tls": 200.0, "espn.reply": 100.0}, connections={"espn": 1})
    for i in range(2499):
        timings(MATCHUP, 11 + i * 0.01, 100.0, {"espn": 90.0, "app": 10.0}, calls={"espn": 1},
                wire={"espn.reply": 90.0})

    [matchup] = build_overview("24h", "backend", now=NOW).routes

    assert matchup.network_requests == 2500
    assert matchup.new_connections == {"espn": pytest.approx(1 / 2500)}
    assert matchup.open_ms == {"espn": 300.0}


def test_a_service_that_says_only_how_long_it_took(timings):
    for minutes_ago, ms, status in ((10, 40.0, 200), (20, 60.0, 503)):
        _point("api.request", minutes_ago, "failed" if status == 503 else "ok", service="sqlmate", subject="POST /query",
               value=ms, labels={"status": str(status)})
    timings(MATCHUP, 10, 500.0, {"app": 500.0})

    [query] = build_overview("24h", "sqlmate", now=NOW).routes
    assert (query.method, query.route, query.requests, query.errors, query.mean_ms) == ("POST", "/query", 2, 1, 50.0)
    assert (query.parts, query.calls, query.network, query.wire, query.browser, query.people) == ({}, {}, {}, {}, {}, 0)

    detail = build_route("POST", "/query", "24h", "sqlmate", now=NOW)
    assert [(r.duration_ms, r.status_code, r.parts, r.version) for r in detail.slowest] == [(60.0, 503, {}, None), (40.0, 200, {}, None)]


def test_the_services_to_pick_from_and_how_many_people_asked(timings):
    for service, name, gone in (("backend", "api.request", None), ("backend", "espn.move", None),
                                ("live-wire", "api.request", None), ("sqlmate", "api.request", NOW)):
        db.execute_sql("INSERT INTO ops.metrics (service, name, about, gone_at) VALUES (%s, %s, 'a thing', %s)", (service, name, gone))
    for user in (11, 11, 24, None):
        timings(MATCHUP, 10, 50.0, {"app": 50.0}, user=user)

    data = build_overview("24h", "backend", now=NOW)
    assert data.services == ["backend", "live-wire"]
    assert data.routes[0].people == 2


def _measures(*metrics):
    for service, name, unit in metrics:
        db.execute_sql("INSERT INTO ops.metrics (service, name, about, unit) VALUES (%s, %s, 'a thing', %s)", (service, name, unit))


def test_all_services_at_once(timings):
    _measures(("backend", "api.request", "ms"), ("data-platform", "api.request", "ms"), ("sqlmate", "api.request", "ms"))
    timings(RANKINGS, 10, 100.0, {"app": 100.0}, browser=(20.0, 60.0, 10.0))
    timings(RANKINGS, 20, 300.0, {"app": 300.0}, status=500)
    timings(RANKINGS, 5, 40.0, None, service="data-platform")   # the same path of another service is a route of its own
    timings("/old", 5, 40.0, None, service="gone")              # a service that no longer says what it measures

    data = build_overview("24h", now=NOW)

    assert (data.service, data.services) == ("all", ["backend", "data-platform", "sqlmate"])
    assert (data.totals.requests, data.totals.errors) == (3, 1)
    assert [(one.service, one.requests, one.errors, one.p50_ms) for one in data.by_service] == [
        ("backend", 2, 1, 200.0), ("data-platform", 1, 0, 40.0)]
    assert [(route.service, route.method, route.route, route.requests, route.mean_ms) for route in data.routes] == [
        ("backend", "GET", RANKINGS, 2, 200.0), ("data-platform", "GET", RANKINGS, 1, 40.0)]
    assert data.routes[0].parts == {"app": 200.0}
    assert (data.routes[0].browser, data.routes[0].browser_requests) == ({"setup": 20.0, "transit": 60.0, "queued": 10.0}, 1)
    assert data.routes[1].parts == {}

    assert build_overview("24h", "backend", now=NOW).by_service == []


def test_what_else_the_services_time(timings):
    _measures(("backend", "api.request", "ms"), ("backend", "ai.answer", "ms"), ("backend", "espn.move", ""),
              ("clock", "job.run", "ms"), ("clock", "job.waited", "ms"), ("flows", "nba.call", "ms"))
    timings(RANKINGS, 10, 100.0, {"app": 100.0})
    for minutes_ago, ms, outcome in ((10, 1000.0, "ok"), (20, 3000.0, "failed"), (60 * 25, 9000.0, "ok")):
        _point("ai.answer", minutes_ago, outcome, value=ms)
    _point("ai.answer", 5, "failed")            # it never came back: it says no time, and it failed
    _point("espn.move", 10, "ok", value=5.0)    # its unit is something else
    _point("job.run", 10, "ok", service="clock", subject="late", value=50.0)
    _point("nba.call", 10, "failed", service="flows")

    timed = build_overview("24h", now=NOW).timed
    assert [(one.service, one.name, one.points, one.failed, one.p50_ms, one.p95_ms, one.max_ms) for one in timed] == [
        ("backend", "ai.answer", 3, 2, 2000.0, 2900.0, 3000.0), ("clock", "job.run", 1, 0, 50.0, 50.0, 50.0),
        ("flows", "nba.call", 1, 1, None, None, None)]
    assert [one.name for one in build_overview("24h", "clock", now=NOW).timed] == ["job.run"]


def test_time_on_our_own_network_is_each_parts_share_over_the_requests_that_recorded_it(timings):
    # Two requests that recorded their wire, one of them with a page's own timing; one that never reached Postgres; and
    # one that recorded none.
    timings(MATCHUP, 10, 100.0, {"postgres": 20.0, "features": 40.0, "app": 40.0},
                 on_wire={"postgres": 2.0, "features": 10.0}, browser=(30.0, 60.0, 2.0))
    timings(MATCHUP, 20, 100.0, {"postgres": 20.0, "features": 40.0, "app": 40.0},
                 on_wire={"postgres": 2.0, "features": 6.0})
    timings(MATCHUP, 30, 80.0, {"app": 80.0}, on_wire={})
    timings(MATCHUP, 60 * 20, 120.0, {"postgres": 60.0, "app": 60.0})

    [matchup] = build_overview("24h", "backend", now=NOW).routes

    assert matchup.parts == {"postgres": 25.0, "features": 20.0, "app": 55.0}
    # Wire was 4 of the 40 ms of Postgres in the requests that recorded it: a tenth of its part.
    # features: 16 of 80 ms, a fifth.
    assert matchup.wire == {"postgres": 2.5, "features": 4.0}
    assert matchup.wire_requests == 3
    assert matchup.browser == {"setup": 30.0, "transit": 60.0, "queued": 2.0}
    assert matchup.browser_requests == 1

    detail = build_route("GET", MATCHUP, "24h", "backend", now=NOW)
    assert detail.route.wire == matchup.wire and detail.route.browser == matchup.browser
    busy = [s for s in detail.series if s.requests]
    assert busy[-1].wire == {"postgres": round(40 / 3 * 0.1, 1), "features": round(80 / 3 * 0.2, 1)}
    assert busy[-1].browser == {"setup": 30.0, "transit": 60.0, "queued": 2.0}
    assert busy[0].wire == {} and busy[0].browser == {}  # the slice of the one that recorded none
    timed = [r for r in detail.slowest if r.browser]
    assert [(r.wire, r.browser) for r in timed] == [
        ({"postgres": 2.0, "features": 10.0}, {"setup": 30.0, "transit": 60.0, "queued": 2.0})]
    assert detail.slowest[0].wire == {} and detail.slowest[0].browser == {}  # the one that recorded none


def test_a_week_is_added_up_from_the_daily_totals(timings):
    _measures(("backend", "api.request", "ms"), ("sqlmate", "api.request", "ms"), ("backend", "ai.answer", "ms"), ("backend", "espn.move", ""))
    for days_ago, ms, status in ((0, 100.0, 200), (0, 400.0, 500), (6, 100.0, 200), (7, 9000.0, 200)):       # the last is too old
        timings(MATCHUP, 60 * 24 * days_ago, ms, {"app": ms}, status=status, user=11)
    timings("/query", 10, 40.0, None, service="sqlmate")
    _point("ai.answer", 60 * 48, "failed", value=3000.0)
    _point("ai.answer", 10, "failed")
    _point("espn.move", 10, "ok", value=5.0)
    db.execute_sql("DELETE FROM ops.metric_points")         # nothing here may read them

    data = build_overview("7d", now=NOW)

    assert data.by_day and data.since == datetime(2026, 10, 14, tzinfo=timezone.utc)
    assert (data.totals.requests, data.totals.errors, data.totals.max_ms, data.totals.mean_ms) == (4, 1, 400.0, 160.0)
    assert [(one.service, one.requests) for one in data.by_service] == [("backend", 3), ("sqlmate", 1)]
    [matchup, query] = data.routes
    assert (matchup.service, matchup.method, matchup.route, matchup.requests, matchup.mean_ms) == ("backend", "GET", MATCHUP, 3, 200.0)
    assert matchup.p50_ms == pytest.approx(100.0, rel=0.05) and matchup.p95_ms == pytest.approx(400.0, rel=0.05)
    assert (matchup.parts, matchup.people, query.route) == ({}, 0, "/query")
    [answers] = data.timed
    assert (answers.name, answers.points, answers.failed, answers.max_ms) == ("ai.answer", 2, 2, 3000.0)
    assert [one.route for one in build_overview("30d", "backend", now=NOW).routes] == [MATCHUP]
    assert build_overview("24h", now=NOW).by_day is False


def test_a_route_is_read_by_day_only_when_it_had_too_many_requests(timings, monkeypatch):
    timings(MATCHUP, 10, 400.0, {"app": 400.0})
    timings(MATCHUP, 20, 100.0, {"app": 100.0}, status=500)
    timings(MATCHUP, 60 * 48, 200.0, {"app": 200.0})
    timings(RANKINGS, 10, 5000.0, {"app": 5000.0})

    few = build_route("GET", MATCHUP, "7d", "backend", now=NOW)
    assert not few.by_day and [r.duration_ms for r in few.slowest] == [400.0, 200.0, 100.0]

    monkeypatch.setattr(latency_service, "READ_AT_MOST", 2)
    many = build_route("GET", MATCHUP, "7d", "backend", now=NOW)
    assert many.by_day and many.slowest == [] and many.route
    assert (many.route.requests, many.route.errors, many.route.max_ms, many.route.parts) == (3, 1, 400.0, {})
    assert [(s.at.day, s.requests, s.errors) for s in many.series] == [
        (14, 0, 0), (15, 0, 0), (16, 0, 0), (17, 0, 0), (18, 1, 0), (19, 0, 0), (20, 2, 1)]
    assert many.series[4].p50_ms == pytest.approx(200.0, rel=0.05)
    assert not build_route("GET", MATCHUP, "24h", "backend", now=NOW).by_day


def test_a_route_goes_without_the_browsers_trips_when_there_are_too_many_to_look_through(timings, monkeypatch):
    timings(MATCHUP, 10, 100.0, {"app": 100.0}, browser=(30.0, 60.0, 2.0))
    for minutes_ago in (20, 30):
        timings(RANKINGS, minutes_ago, 100.0, {"app": 100.0}, browser=(30.0, 60.0, 2.0))
    monkeypatch.setattr(latency_service, "READ_AT_MOST", 2)

    week = build_route("GET", MATCHUP, "7d", "backend", now=NOW)
    assert week.trips_left_out and not week.by_day and week.route
    assert (week.route.parts, week.route.browser, week.route.browser_requests, week.slowest[0].browser) == ({"app": 100.0}, {}, 0, {})
    day = build_route("GET", MATCHUP, "24h", "backend", now=NOW)
    assert not day.trips_left_out and day.route and day.route.browser_requests == 1 and day.slowest[0].browser


def test_a_read_that_takes_too_long_is_cut_off_and_says_so(integration_db, monkeypatch):
    monkeypatch.setattr(metric_reads, "CUT_OFF_MS", 20)
    with pytest.raises(TooSlowToReadError) as stopped:
        with snapshot():
            db.execute_sql("SELECT pg_sleep(5)")
    assert stopped.value.status_code == 504
    assert db.execute_sql("SELECT current_setting('statement_timeout')").fetchone() == ("0",)      # only in there


def test_what_the_backend_asked_the_features_service(metric_tables):
    for minutes_ago, ms, own in ((10, 100.0, 60.0), (20, 200.0, 80.0), (30, 300.0, None)):
        _point("features.answer", minutes_ago, "ok", subject="stream_plan", value=ms, detail=own and {"service_ms": own})
    _point("features.answer", 5, "failed", subject="stream_plan", why="answered 503", value=20.0, detail={"team_id": 24})
    _point("features.answer", 4, "refused", subject="day_plan", why="not asked again so soon after it was slow")
    _point("features.answer", 3, "failed", subject="day_plan", why="ReadTimeout")
    _point("features.answer", 60 * 25, "failed", subject="day_plan", why="ReadTimeout")      # outside the day

    data = build_questions("24h", now=NOW)

    streams, days = data.questions
    assert (streams.question, streams.answered, streams.failed, streams.not_asked) == ("stream_plan", 3, 1, 0)
    assert (streams.trip.p50_ms, streams.trip.p95_ms, streams.service.p50_ms) == (200.0, 290.0, 70.0)
    assert (days.question, days.answered, days.failed, days.not_asked, days.trip.p50_ms) == ("day_plan", 0, 1, 1, None)
    assert streams.last_at == NOW - timedelta(minutes=5)
    assert [(f.question, f.why, f.ms, f.detail) for f in data.failures] == [
        ("day_plan", "ReadTimeout", None, {}), ("stream_plan", "answered 503", 20.0, {"team_id": 24})]
