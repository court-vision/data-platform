"""Guests (usr.guests: people looking at a league without an account) have teams like everybody else, and no job
that goes through every team is for them."""

import json
from datetime import datetime
from types import SimpleNamespace

import pytest

from core.settings import settings
from cv_core.db.models.guests import Guest
from cv_core.db.models.leagues import League
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User
from db.base import db
from pipelines import lineup_snapshots
from pipelines.context import PipelineContext
from pipelines.daily_matchup_scores import DailyMatchupScoresPipeline
from services.facts import espn_watermark, league_copy, ledger_rebuild
from services.facts.ledger_rebuild import LeagueKey

pytestmark = pytest.mark.integration

GUEST, ACCOUNT, ALSO_A_GUEST = 1, 2, 3


@pytest.fixture(autouse=True)
def three_teams(integration_db, teams, monkeypatch):
    """An account and a guest in one league, and a league that only a guest looks at."""
    db.execute_sql("TRUNCATE usr.leagues RESTART IDENTITY CASCADE")
    monkeypatch.setattr(settings, "espn_year", 2027)
    shared, theirs = (League.create(provider="espn", provider_league_id=n, season=2027).id for n in ("555", "556"))
    for user, league in ((GUEST, shared), (ACCOUNT, shared), (ALSO_A_GUEST, theirs)):
        User.insert(user_id=user, email=f"{user}@example.com").execute()
        if user != ACCOUNT:
            Guest.insert(user=user, token_hash=str(user)).execute()
        Team.insert(team_id=user, user_id=user, team_identifier=str(user), league=league, league_info=json.dumps(
            {"provider": "espn", "league_id": 555, "year": 2027, "team_name": f"Team {user}"})).execute()
    yield SimpleNamespace(shared=shared, theirs=theirs)
    db.execute_sql("TRUNCATE usr.leagues RESTART IDENTITY CASCADE")


def test_the_copies_are_of_the_leagues_of_accounts_and_read_as_them(three_teams):
    assert [league for league, _ in league_copy.leagues()] == [three_teams.shared]
    assert [s.team_id for s in league_copy._load(three_teams.shared).sign_ins] == [ACCOUNT]
    assert league_copy._load(three_teams.theirs) is None


def test_espns_day_is_read_and_waited_for_by_the_teams_of_accounts():
    team, _ = espn_watermark._first_espn_league()
    assert team.team_id == ACCOUNT
    assert espn_watermark._espn_team_ids() == [ACCOUNT]


def test_the_ledger_and_the_lineup_snapshots_are_of_the_teams_of_accounts():
    [(team_id, info)] = ledger_rebuild._teams()
    assert (team_id, json.loads(info)["team_name"]) == (ACCOUNT, "Team 2")
    assert [t.team_id for t in lineup_snapshots._load_teams()] == [ACCOUNT]


def test_a_league_keeps_its_scoring_once_no_account_has_a_team_in_it(three_teams):
    """Its stored days go on being scored for a while, by its own rules and never the default points."""
    League.update(scoring_type="points", point_weights={"pts": 3.0}, settings_synced_at=datetime(2026, 12, 25)).where(
        League.id == three_teams.theirs).execute()
    scoring = ledger_rebuild.league_scoring(ledger_rebuild.league_of(LeagueKey("espn", "556", 2027)))
    assert scoring.point_weights["pts"] == 3.0
    assert ledger_rebuild.league_of(LeagueKey("espn", "557", 2027)) is None


def test_the_nightly_matchup_scores_are_read_for_the_teams_of_accounts(monkeypatch):
    asked = []
    pipeline = DailyMatchupScoresPipeline()
    monkeypatch.setattr(pipeline, "_get_current_matchup_info", lambda today: {"matchup_number": 9, "day_index": 3})
    monkeypatch.setattr(pipeline, "_fetch_espn_matchup", lambda info, name, period: asked.append(name))
    with pytest.raises(RuntimeError, match="0 of 1 teams"):      # this ESPN has no matchup to give
        pipeline.execute(PipelineContext("daily_matchup_scores"))
    assert asked == ["Team 2"]
