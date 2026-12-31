"""A football team is a saved team like any other, and no job of the basketball night is for it: read as a basketball
league, its number is somebody else's."""

import json
from types import SimpleNamespace

import pytest

from core.settings import settings
from cv_core.db.models.leagues import League
from cv_core.db.models.notifications import NotificationPreference
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User
from db.base import db
from pipelines import lineup_snapshots
from pipelines.context import PipelineContext
from pipelines.daily_actions import DailyActionsPipeline
from pipelines.daily_matchup_scores import DailyMatchupScoresPipeline
from services.facts import espn_watermark, league_copy, ledger_rebuild
from services.steps.pre_game_schedule import load_teams

pytestmark = pytest.mark.integration

BASKETBALL, FOOTBALL, FOOTBALL_UNREAD = 1, 2, 3


@pytest.fixture(autouse=True)
def three_teams(integration_db, teams, monkeypatch):
    """One user's basketball team, a football team in a league of the same number, and one whose league was never
    stored. Daily actions are at act for the account."""
    db.execute_sql("TRUNCATE usr.leagues RESTART IDENTITY CASCADE")
    monkeypatch.setattr(settings, "espn_year", 2027)
    nba, nfl = (League.create(provider="espn", sport=sport, provider_league_id="555", season=2027).id for sport in ("nba", "nfl"))
    User.insert(user_id=1, email="fan@example.com").execute()
    NotificationPreference.insert(user=1, daily_actions_level="act").execute()
    for team_id, league, sport in ((BASKETBALL, nba, None), (FOOTBALL, nfl, "nfl"), (FOOTBALL_UNREAD, None, "nfl")):
        info = {"provider": "espn", "league_id": 555, "year": 2027, "team_name": f"Team {team_id}"}
        Team.insert(team_id=team_id, user_id=1, team_identifier=str(team_id), league=league,
                    league_info=json.dumps(info if sport is None else {**info, "sport": sport})).execute()
    yield SimpleNamespace(nba=nba, nfl=nfl)
    db.execute_sql("TRUNCATE usr.leagues RESTART IDENTITY CASCADE")


def test_espns_basketball_day_is_read_by_a_basketball_team():
    team, _ = espn_watermark._first_espn_league()
    assert team.team_id == BASKETBALL
    assert espn_watermark._espn_team_ids() == [BASKETBALL]


def test_the_ledger_and_the_lineup_snapshots_are_of_basketball_teams():
    assert [team_id for team_id, _ in ledger_rebuild._teams()] == [BASKETBALL]
    assert [t.team_id for t in lineup_snapshots._load_teams()] == [BASKETBALL]


def test_the_copies_are_of_basketball_leagues(three_teams):
    assert [league for league, _ in league_copy.leagues()] == [three_teams.nba]
    assert league_copy._load(three_teams.nfl) is None


def test_nothing_is_sent_before_a_basketball_night_for_a_football_team():
    assert set(load_teams()) == {BASKETBALL}
    assert [team.team_id for _, team in DailyActionsPipeline._teams_at_act()] == [BASKETBALL]


def test_the_nightly_matchup_scores_are_basketballs(monkeypatch):
    asked = []
    pipeline = DailyMatchupScoresPipeline()
    monkeypatch.setattr(pipeline, "_get_current_matchup_info", lambda today: {"matchup_number": 9, "day_index": 3})
    monkeypatch.setattr(pipeline, "_fetch_espn_matchup", lambda info, name, period: asked.append(name))
    with pytest.raises(RuntimeError, match="0 of 1 teams"):      # this ESPN has no matchup to give
        pipeline.execute(PipelineContext("daily_matchup_scores"))
    assert asked == ["Team 1"]
