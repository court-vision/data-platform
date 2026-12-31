"""
The ESPN watermark probe (docs/PENDING_PROD_CHECKS.md #4).

It answers whether ESPN advances `latestScoringPeriod` before or after
`totalPoints` absorbs the previous day — the one assumption the live-score
watermark design rests on. Because it runs inside the post-game poll, the thing
that matters most is that it can never affect whether a pipeline runs.
"""

from datetime import date
from types import SimpleNamespace

from freezegun import freeze_time

import pytest

from services.facts import espn_watermark


def _payload(period=135, matchup_period=22, home=1234.5, away=1200.0):
    return {
        "status": {"latestScoringPeriod": period, "currentMatchupPeriod": matchup_period},
        "schedule": [
            {"matchupPeriodId": matchup_period - 1, "home": {"totalPoints": 1.0}, "away": {"totalPoints": 2.0}},
            {"matchupPeriodId": matchup_period, "home": {"totalPoints": home}, "away": {"totalPoints": away}},
        ],
    }


@pytest.fixture
def league(monkeypatch):
    monkeypatch.setattr(
        espn_watermark, "_first_espn_league",
        lambda: (SimpleNamespace(team_id=1), {"year": 2027, "league_id": 5, "espn_s2": "s", "swid": "w"}),
    )


@pytest.fixture
def logged(monkeypatch):
    records = []
    monkeypatch.setattr(espn_watermark.log, "info", lambda event, **kw: records.append((event, kw)))
    monkeypatch.setattr(espn_watermark.log, "warning", lambda event, **kw: records.append((event, kw)))
    return records


@pytest.mark.unit
class TestWatermarkProbe:
    def test_logs_the_period_beside_the_totals(self, league, logged, monkeypatch):
        monkeypatch.setattr(espn_watermark, "_fetch_espn_league", lambda li, views: _payload())
        observed = espn_watermark.probe_espn_watermark()
        assert observed.latest_scoring_period == 135
        # The gate needs the matchup period too — it scopes the stored
        # watermarks it compares against to the period ESPN is currently on.
        assert observed.current_matchup_period == 22
        event, fields = next(r for r in logged if r[0] == "espn_watermark_probe")
        assert fields["latest_scoring_period"] == 135
        assert fields["current_matchup_period"] == 22
        # Both must be on the same line, or Δ cannot be computed from the logs.
        assert fields["home_total_points"] == 1234.5
        assert fields["away_total_points"] == 1200.0

    def test_requests_both_views(self, league, logged, monkeypatch):
        seen = {}
        def fake(li, views):
            seen["views"] = views
            return _payload()
        monkeypatch.setattr(espn_watermark, "_fetch_espn_league", fake)
        espn_watermark.probe_espn_watermark()
        # mSettings alone carries no totalPoints, which is the whole measurement.
        assert "mMatchup" in seen["views"] and "mSettings" in seen["views"]

    def test_picks_the_current_matchup_period_not_the_first(self, league, logged, monkeypatch):
        monkeypatch.setattr(espn_watermark, "_fetch_espn_league", lambda li, views: _payload(home=99.0))
        espn_watermark.probe_espn_watermark()
        _, fields = next(r for r in logged if r[0] == "espn_watermark_probe")
        assert fields["home_total_points"] == 99.0

    @pytest.mark.parametrize("payload", [
        {},                                            # empty body
        {"status": {}},                                # no scoring period
        {"status": {"latestScoringPeriod": 0}},        # preseason
        {"status": {"latestScoringPeriod": 7}},        # no schedule block
    ])
    def test_degrades_on_thin_payloads(self, league, logged, monkeypatch, payload):
        monkeypatch.setattr(espn_watermark, "_fetch_espn_league", lambda li, views: payload)
        espn_watermark.probe_espn_watermark()  # must not raise

    def test_never_raises_when_espn_fails(self, league, logged, monkeypatch):
        def boom(li, views):
            raise RuntimeError("ESPN is down")
        monkeypatch.setattr(espn_watermark, "_fetch_espn_league", boom)
        assert espn_watermark.probe_espn_watermark() is None
        assert any(r[0] == "espn_watermark_probe_failed" for r in logged)

    def test_no_espn_league_is_not_an_error(self, logged, monkeypatch):
        monkeypatch.setattr(espn_watermark, "_first_espn_league", lambda: (None, None))
        assert espn_watermark.probe_espn_watermark() is None


@pytest.fixture
def stored(monkeypatch):
    """Stand in for the two DB reads the gate makes, so it stays a unit test."""
    def _install(baselines):
        monkeypatch.setattr(espn_watermark, "_espn_team_ids", lambda: list(baselines))
        monkeypatch.setattr(
            espn_watermark, "_espn_baselines", lambda ids, period: dict(baselines)
        )
    return _install


@pytest.mark.unit
class TestGateReusesTheProbe:
    def test_gate_does_not_refetch_when_given_an_observation(self, league, stored, monkeypatch):
        """Instrumentation must not double the request rate against ESPN."""
        reached = []
        monkeypatch.setattr(
            espn_watermark, "_first_espn_league",
            lambda: reached.append("looked-up") or (SimpleNamespace(team_id=1), {"league_id": 5}),
        )
        fetches = []
        monkeypatch.setattr(espn_watermark, "_fetch_espn_league",
                            lambda li, views: fetches.append(views) or _payload())
        stored({1: 134})

        with freeze_time("2026-03-05T07:00:00Z"):  # 01:00 CST, before the fallback
            decision = espn_watermark.scoring_period_advanced(
                date(2026, 3, 4), espn_watermark.EspnObservation(135, 22)
            )

        assert reached, "gate short-circuited before the fetch path — the test proves nothing"
        assert fetches == [], "gate refetched despite being handed the probe's value"
        assert decision.run and decision.reason == "period_advanced"

    def test_gate_still_fetches_when_no_observation_is_supplied(self, league, stored, monkeypatch):
        """The reuse path must not have removed the gate's own ability to look."""
        fetches = []
        monkeypatch.setattr(espn_watermark, "_fetch_espn_league",
                            lambda li, views: fetches.append(views) or _payload())
        stored({1: 134})

        with freeze_time("2026-03-05T07:00:00Z"):
            decision = espn_watermark.scoring_period_advanced(date(2026, 3, 4))

        assert fetches == ["mSettings"], f"expected one mSettings fetch, got {fetches}"
        assert decision.run

    def test_espn_unreachable_waits_rather_than_running(self, league, stored, monkeypatch):
        """An outage used to mean a failing run every 15 minutes all night.

        The gate and the pipeline call the same ESPN API, so a gate that cannot
        reach it has no reason to believe the pipeline could.
        """
        def boom(li, views):
            raise RuntimeError("ESPN is down")
        monkeypatch.setattr(espn_watermark, "_fetch_espn_league", boom)
        stored({1: 134})

        with freeze_time("2026-03-05T07:00:00Z"):  # 01:00 CST
            decision = espn_watermark.scoring_period_advanced(date(2026, 3, 4))

        assert not decision.run
        assert decision.reason == "espn_unavailable_waiting"

    def test_matchup_period_scopes_the_stored_watermarks(self, league, monkeypatch):
        """The period ESPN reports is the period the baselines are read from."""
        monkeypatch.setattr(espn_watermark, "_fetch_espn_league", lambda li, views: _payload())
        monkeypatch.setattr(espn_watermark, "_espn_team_ids", lambda: [1])
        seen = {}
        def baselines(ids, period):
            seen["period"] = period
            return {1: 134}
        monkeypatch.setattr(espn_watermark, "_espn_baselines", baselines)

        with freeze_time("2026-03-05T07:00:00Z"):
            espn_watermark.scoring_period_advanced(date(2026, 3, 4))

        assert seen["period"] == 22


@pytest.fixture
def saved_teams(monkeypatch):
    """Stand in for `usr.teams`; hydrating just echoes the stored league_info."""
    import json

    from core.settings import settings
    from cv_core.db.models.teams import Team
    from cv_core.db import credentials

    monkeypatch.setattr(settings, "espn_year", 2027)
    monkeypatch.setattr(
        credentials, "hydrate", lambda team, league_info: dict(league_info, hydrated=True)
    )

    def _install(rows):
        teams = [
            SimpleNamespace(team_id=team_id, league_info=json.dumps(info))
            for team_id, info in rows
        ]
        # Which of them are guests' is a question for the database: tests/integration/test_guests_left_out.py
        monkeypatch.setattr(Team, "select", classmethod(
            lambda cls, *a: SimpleNamespace(where=lambda *_: iter(teams))))

    return _install


@pytest.mark.unit
class TestTheGateReadsThisSeason:
    """Saved teams from an earlier season stay in `usr.teams`.

    The gate used to read the first ESPN team it found, and on 2026-11-16 that
    was an earlier season's: ESPN answered day 175, every current team looked
    unseeded in that league's matchup period, so the gate said "period_advanced"
    on every poll and spent its retries before midnight instead of waiting for
    ESPN's batch.
    """

    def test_the_probe_league_skips_earlier_seasons_and_yahoo(self, saved_teams):
        saved_teams([
            (3, {"provider": "espn", "league_id": 1, "year": 2026}),
            (8, {"provider": "yahoo", "year": 2027}),
            (23, {"provider": "espn", "league_id": 2, "year": 2027}),
        ])
        team, league_info = espn_watermark._first_espn_league()
        assert team.team_id == 23
        assert league_info["league_id"] == 2
        assert league_info["hydrated"] is True

    def test_no_league_this_season_means_no_league(self, saved_teams):
        """The gate's "no ESPN league" branch runs once a night; a dead league
        would hold it open every poll instead."""
        saved_teams([(3, {"provider": "espn", "league_id": 1, "year": 2026})])
        assert espn_watermark._first_espn_league() == (None, None)

    def test_a_team_without_a_year_is_this_seasons(self, saved_teams):
        saved_teams([(5, {"league_id": 9})])  # provider and year both defaulted
        team, _ = espn_watermark._first_espn_league()
        assert team.team_id == 5

    def test_the_baselines_cover_this_seasons_espn_teams_only(self, saved_teams):
        saved_teams([
            (3, {"provider": "espn", "year": 2026}),
            (8, {"provider": "yahoo", "year": 2027}),
            (21, {"provider": "espn", "year": 2027}),
            (23, {"provider": "espn", "year": "2027"}),
            (40, {"provider": "espn", "year": "not a year"}),
        ])
        assert espn_watermark._espn_team_ids() == [21, 23]
