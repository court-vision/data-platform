"""The data platform writes `nba` and `league`, and of the backend's tables only what crosses the line on purpose. Postgres
refuses the rest (the backend's migration 0102, cv_core/service_role.py)."""

import json
from datetime import date, datetime
from types import SimpleNamespace

import psycopg2
import pytest
from cryptography.fernet import Fernet
from cv_core import crypto
from cv_core.db.models.notifications import NotificationLog
from cv_core.db.models.provider_connections import ProviderConnection
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User

from db.base import db
from pipelines import rankings_view
from pipelines.daily_actions import DailyActionsPipeline
from pipelines.daily_matchup_scores import DailyMatchupScoresPipeline
from pipelines.lineup_alerts import LineupAlertsPipeline

pytestmark = pytest.mark.integration

TODAY = date(2026, 12, 28)
RENEWED = {"access_token": "new", "refresh_token": "newer", "token_expiry": "2026-12-28T20:00:00"}


class Log:
    def __init__(self):
        self.said = []

    def __getattr__(self, level):
        return lambda event, **said: self.said.append((level, event, said))


def as_the_service(sql: str) -> None:
    """Sends it as the service's own code does: on its connection, in its role."""
    db.cursor().execute(sql)


@pytest.mark.parametrize("sql", [
    "INSERT INTO usr.users (email) VALUES ('wemby@example.com')",
    "UPDATE usr.teams SET user_id = 1",
    "UPDATE usr.provider_connections SET auth_failed_at = now()",
    "DELETE FROM usr.roster_moves",
    "INSERT INTO ops.metrics (service, name, about) VALUES ('data-platform', 'x', 'x')",
    "CREATE TABLE nba.of_our_own (id int)",
])
def test_a_write_to_another_service_s_tables_is_refused(integration_db, sql):
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        as_the_service(sql)


def test_it_writes_its_own_tables(integration_db):
    as_the_service("DELETE FROM nba.player_ownership WHERE false")
    as_the_service("DELETE FROM league.league_copies WHERE false")


def renew(team: Team) -> list:
    ctx = SimpleNamespace(log=Log())
    DailyMatchupScoresPipeline()._update_yahoo_tokens(ctx, team, json.loads(team.league_info), RENEWED)
    return ctx.log.said


def test_a_renewed_yahoo_sign_in_is_kept_and_nothing_else_of_the_row(teams, monkeypatch):
    keyring = f"1:{Fernet.generate_key().decode()}"
    monkeypatch.setattr(crypto, "_keys_source", lambda: keyring)
    crypto.reset_cache()
    text, version = crypto.encrypt("{}")
    teams.add(7, provider="yahoo")
    row = ProviderConnection.create(user=7, provider="yahoo", secret_ciphertext=text, key_version=version)
    Team.update(provider_connection=row.id).where(Team.team_id == 7).execute()
    team = Team.get_by_id(7)

    said = renew(team)

    assert said == [("debug", "yahoo_tokens_refreshed", {"team_id": 7, "store": "encrypted"})]
    kept = ProviderConnection.get_by_id(row.id)
    assert json.loads(crypto.decrypt(kept.secret_ciphertext, kept.key_version))["yahoo_access_token"] == "new"
    crypto.reset_cache()


def test_a_sign_in_still_in_league_info_is_kept_there_and_a_change_made_meanwhile_stays(teams):
    teams.add(7, provider="yahoo")
    team = Team.get_by_id(7)
    Team.update(team_identifier="renamed").where(Team.team_id == 7).execute()       # the backend, while Yahoo was asked

    said = renew(team)

    assert said == [("debug", "yahoo_tokens_refreshed", {"team_id": 7})]
    kept = Team.get_by_id(7)
    assert json.loads(kept.league_info)["yahoo_refresh_token"] == "newer"
    assert kept.team_identifier == "renamed"


@pytest.mark.parametrize("pipeline", [LineupAlertsPipeline, DailyActionsPipeline])
def test_an_alert_is_noted_and_corrected(teams, pipeline):
    teams.add(7)
    user, team = User.get_by_id(7), Team.get_by_id(7)
    log = pipeline._upsert_log if pipeline is DailyActionsPipeline else pipeline()._upsert_log

    log(user, team, TODAY, status="failed", error_message="refused")
    log(user, team, TODAY, status="sent")

    assert [(n.status, n.error_message) for n in NotificationLog.select()] == [("sent", None)]


def test_the_rankings_are_refreshed_by_their_owner(integration_db):
    log = Log()
    assert rankings_view.refresh_rankings(log) is True
    assert log.said[-1][1] == "rankings_refreshed"
    assert rankings_view.refresh_rankings(log) is True          # filled now, so nobody who reads it waits
    assert log.said[-1][2]["mode"] == "concurrent"
