from __future__ import annotations

import json
import os
from datetime import date, datetime, timezone
from pathlib import Path

import metrics_client
import pytest
from freezegun import freeze_time
from psycopg2 import OperationalError

from db.base import db
from cv_core.db.models.nba.teams import NBATeam
from cv_core.db.models.notifications import NotificationLog, NotificationPreference, NotificationTeamPreference
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User
from cv_core.service_role import owner_for_tests

from tests import metric_tables as metric_tables_module
from tests.schema import migrate


@pytest.fixture(scope="session")
def integration_db():
    """The test database, at the newest migration. The service's code works on it as in production, in the role that may
    write only its own tables; what a test itself sends may write any."""
    try:
        migrate()
    except OperationalError as exc:
        if os.environ.get("CI"):
            raise               # skipped, the whole run would be green without a test
        pytest.skip(f"Integration DB unavailable: {exc}")

    db.connect(reuse_if_open=True)
    with owner_for_tests(db, "data_platform", Path(__file__).parents[2]):
        # Ensure required dimension values are present for FK constraints.
        NBATeam.seed_teams()

        yield db

    if not db.is_closed():
        db.close()


@pytest.fixture
def metric_tables(integration_db):
    """The metrics proxy's tables, empty."""
    metric_tables_module.empty()
    yield
    metric_tables_module.empty()


@pytest.fixture
def proxy(metric_tables, monkeypatch):
    """The metrics proxy, stood in for: what is measured is in its tables once `metrics_client.flush` returns."""
    with metrics_client.recording() as points:
        def flush(timeout):
            metric_tables_module.keep(points)
            points.clear()
            return True

        monkeypatch.setattr(metrics_client, "flush", flush)
        yield


@pytest.fixture
def engine(monkeypatch):
    """The pricing engine, stood in for by plain figures off this database
    (tests/engine_standin.py): the morning pipeline, the analyst and the editor's preview
    ask it for their numbers. Returns the stand-in, which records what was asked and can
    be taken down (`engine.down = "features_http_503"`)."""
    from tests import engine_standin

    return engine_standin.install(monkeypatch)


@pytest.fixture
def late_scratches(integration_db, monkeypatch):
    """What the availability source's look passes on to the late-scratch swap (services/source_flow.py), whoever
    wrote it: ask it with the time of the look (UTC), and it answers with what is new since it was last asked."""
    from services import source_flow

    monkeypatch.setattr(source_flow, "_heard_verdicts", lambda scratches: [])       # Dime's teams: test_source_flow.py
    (began,), = db.execute_sql("SELECT clock_timestamp()").fetchall()
    mark = began.isoformat()                                    # the database's clock is never frozen

    def look(at: str) -> list:
        nonlocal mark
        with freeze_time(at):
            answer = source_flow._verdicts("", mark, datetime.fromisoformat(at).replace(tzinfo=timezone.utc))
        mark = answer.mark or mark
        return answer.late_scratches

    return look


class Teams:
    """The accounts' teams: what is switched on for each, and whom Dime has on a roster."""

    def add(self, team_id: int, *, account: dict | None = None, provider: str = "espn", sport: str = "nba", **own) -> int:
        """A team with an account of its own. `account` and `own` are the notification settings of the two."""
        User.insert(user_id=team_id, email=f"{team_id}@example.com").execute()
        Team.insert(team_id=team_id, user_id=team_id, team_identifier=str(team_id),
                    league_info=json.dumps({"provider": provider, "sport": sport})).execute()
        NotificationPreference.create(user=team_id, **{"lineup_alerts_enabled": False, **(account or {})})
        if own:
            NotificationTeamPreference.create(user=team_id, team_id=team_id, **own)
        return team_id

    def dime(self, team_id: int, *players: int, paused: bool = False, listens: bool = True) -> int:
        """Dime runs a team, and last read these players on it."""
        self.add(team_id)
        db.execute_sql(
            "INSERT INTO usr.autopilot (team_id, user_id, paused_at, paused_by, ai_rows) VALUES (%s, %s, %s, %s, %s)",
            (team_id, team_id, datetime(2026, 1, 1) if paused else None, "user" if paused else None,
             ["late_scratch"] if listens else []))
        for player in players:
            db.execute_sql("INSERT INTO usr.autopilot_rosters (team_id, player_id) VALUES (%s, %s)", (team_id, player))
        return team_id

    def settle(self, team_id: int, kind: str, day: date, status: str = "sent") -> None:
        """A team's day is done for an automation, as its pipeline logs it."""
        key = {"user": team_id, "team_id": team_id, "notification_type": kind, "notification_date": day}
        row, _ = NotificationLog.get_or_create(**key)
        NotificationLog.update(status=status).where(NotificationLog.id == row.id).execute()


@pytest.fixture
def teams(integration_db):
    """No team yet."""
    db.execute_sql("TRUNCATE usr.users, usr.teams RESTART IDENTITY CASCADE")
    yield Teams()
    db.execute_sql("TRUNCATE usr.users, usr.teams RESTART IDENTITY CASCADE")


@pytest.fixture(autouse=True)
def clean_integration_tables(integration_db):
    """Reset mutable integration tables between tests."""
    db.execute_sql(
        """
        TRUNCATE TABLE
          league.lineup_snapshot_players,
          league.lineup_snapshots,
          nba.availability_reports,
          nba.player_availability,
          nba.player_injuries,
          nba.news_claims,
          nba.news_item_players,
          nba.news_item_teams,
          nba.news_items,
          nba.player_ownership,
          nba.player_rolling_stats,
          nba.team_stats,
          nba.live_player_stats,
          nba.live_game_score_snapshots,
          nba.game_plays,
          nba.game_play_feeds,
          nba.morning_inputs,
          nba.injury_report_lines,
          nba.injury_reports,
          nba.player_season_stats,
          nba.player_game_stats,
          nba.games,
          nba.players,
          nba.pipeline_runs,
          nba.pipeline_batches
        RESTART IDENTITY CASCADE
        """
    )
    yield
