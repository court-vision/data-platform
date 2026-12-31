"""
The matchup scores wait for ESPN's nightly batch themselves (pipelines/daily_matchup_scores.py, and EspnDay in
services/facts/espn_watermark.py): what one run of a night's says at each hour, and when it has the night's own.
"""

import json
from datetime import date, datetime, timedelta, timezone

import pytest
from freezegun import freeze_time

from core.settings import settings
from cv_core.db.models.nba.games import Game
from cv_core.db.models.stats.daily_matchup_score import DailyMatchupScore
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User
from db.base import db
from pipelines.context import UNASKED
from pipelines.daily_matchup_scores import DailyMatchupScoresPipeline
from schemas.common import ApiStatus
from services.facts import espn_watermark

pytestmark = pytest.mark.integration

NIGHT = date(2026, 3, 4)            # ESPN's scoring period 135, say; its batch moves ESPN to 136 on the 5th
OURS, ALSO_OURS = 1, 2


def et(hour: int, minute: int = 0) -> datetime:
    """Eastern standard time on March 5, as UTC."""
    return datetime(2026, 3, 5, hour, minute, tzinfo=timezone.utc) + timedelta(hours=5)


class Espn:
    """ESPN's league: the scoring period it is on, and each team's total."""

    def __init__(self):
        self.period, self.totals, self.down, self.reads = 135, {OURS: 100.0, ALSO_OURS: 90.0}, False, 0

    def status(self):
        return None if self.down else espn_watermark.EspnObservation(self.period, 9)

    def matchup(self, info, name, matchup_period):
        self.reads += 1
        total = self.totals.get(int(name.split()[-1]))
        if self.down or total is None:
            raise RuntimeError("ESPN is down")
        return {"team_name": name, "opponent_team_name": "Them", "current_score": total, "opponent_current_score": 80.0,
                "scoring_period_id": self.period, "scoring_period_source": "provider", "matchup_period": 9}


@pytest.fixture
def espn(integration_db, teams, monkeypatch):
    db.execute_sql("CREATE SCHEMA IF NOT EXISTS stats_s2")
    db.create_tables([DailyMatchupScore], safe=True)
    DailyMatchupScore.delete().execute()
    monkeypatch.setattr(settings, "espn_year", 2026)
    User.insert(user_id=1, email="one@example.com").execute()
    for team in (OURS, ALSO_OURS):
        Team.insert(team_id=team, user_id=1, team_identifier=str(team), league_info=json.dumps(
            {"provider": "espn", "league_id": 555, "year": 2026, "team_name": f"Team {team}"})).execute()
        # Yesterday's row, which covers through the day before the night
        DailyMatchupScore.insert(team_id=team, team_name=f"Team {team}", matchup_period=9, opponent_team_name="Them",
                                 date=NIGHT, day_of_matchup=2, current_score=60, opponent_current_score=50,
                                 scoring_period_id=135).execute()
    league = Espn()
    monkeypatch.setattr(espn_watermark, "probe_espn_watermark", league.status)
    monkeypatch.setattr(espn_watermark, "night_period", lambda night: 135)
    monkeypatch.setattr(DailyMatchupScoresPipeline, "_get_current_matchup_info",
                        lambda self, today: {"matchup_number": 9, "day_index": 3})
    monkeypatch.setattr(DailyMatchupScoresPipeline, "_fetch_espn_matchup",
                        lambda self, info, name, period: league.matchup(info, name, period))
    yield league
    DailyMatchupScore.delete().execute()
    Game.delete().execute()


def run(at: datetime, **how):
    with freeze_time(at):
        return DailyMatchupScoresPipeline()._run_sync(**({"nba_date": NIGHT, "options": UNASKED} | how))


def stored():
    rows = DailyMatchupScore.select().where(DailyMatchupScore.date == date(2026, 3, 5)).order_by(DailyMatchupScore.team_id)
    return [(row.team_id, float(row.current_score), row.scoring_period_id) for row in rows]


def test_it_waits_for_espns_day_and_stores_it_once(espn):
    waits = run(et(3))
    assert waits.waiting and waits.until == et(3, 15) and espn.reads == 0 and stored() == []
    assert run(et(3, 20)).until == et(3, 30)        # and never past the time it stops waiting

    espn.period, espn.totals = 136, {OURS: 130.0, ALSO_OURS: 95.0}
    done = run(et(3, 22))
    assert (done.status, done.until, done.waiting) == (ApiStatus.SUCCESS, None, False)
    assert stored() == [(OURS, 130.0, 136), (ALSO_OURS, 95.0, 136)]

    again = run(et(3, 23))                          # the answer was lost
    assert again.status == ApiStatus.SUCCESS and again.until is None and espn.reads == 2


def test_a_team_that_was_missed_is_worth_another_run(espn):
    espn.period, espn.totals = 136, {OURS: 130.0}
    partly = run(et(3, 5))
    assert partly.status == ApiStatus.SUCCESS and partly.until == et(3, 20) and len(stored()) == 1
    espn.totals[ALSO_OURS] = 95.0
    whole = run(et(3, 20))
    assert whole.until is None and len(stored()) == 2


def test_from_half_past_three_what_there_is_is_stored_and_the_batch_still_waited_for(espn):
    first = run(et(3, 30))
    assert first.status == ApiStatus.SUCCESS and first.until == et(3, 45)
    kept = run(et(3, 45))
    assert kept.waiting and kept.until == et(4) and espn.reads == 2     # stored once: it only waits now
    espn.period, espn.totals = 136, {OURS: 130.0, ALSO_OURS: 95.0}
    assert run(et(4)).until is None
    assert [period for _, _, period in stored()] == [136, 136]


def test_espn_down_is_waited_for_until_half_past_three_and_then_a_failure(espn):
    espn.down = True
    assert run(et(3, 10)).until == et(3, 25)
    failed = run(et(3, 30))
    assert failed.status == ApiStatus.ERROR and not failed.waiting


def test_a_day_that_has_turned_before_its_totals_isnt_ready(espn):
    espn.period, espn.totals = 136, {OURS: 60.0, ALSO_OURS: 60.0}
    DailyMatchupScore.update(opponent_current_score=80).execute()
    waits = run(et(3, 5))
    assert waits.waiting and waits.until is None and stored() == []


def test_with_no_espn_team_there_is_nothing_to_wait_for(espn):
    Team.delete().execute()
    assert run(et(3)).until is None and run(et(3)).status == ApiStatus.SUCCESS


def test_a_run_by_hand_stores_what_there_is(espn):
    assert run(et(1), nba_date=None, options=None).status == ApiStatus.SUCCESS and len(stored()) == 2
