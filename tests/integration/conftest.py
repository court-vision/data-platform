from __future__ import annotations

import json
from datetime import date, datetime

import metrics_client
import pytest
from peewee import OperationalError

from db.base import db
from cv_core.db.models.nba.availability import AvailabilityReport, PlayerAvailability
from cv_core.db.models.nba.game_plays import GamePlay, GamePlayFeed
from cv_core.db.models.nba.games import Game
from db.models.nba.injury_reports import InjuryReport, InjuryReportLine
from cv_core.db.models.nba.live_game_score_snapshots import LiveGameScoreSnapshot
from cv_core.db.models.nba.live_player_stats import LivePlayerStats
from db.models.nba.morning_inputs import MorningInputs
from cv_core.db.models.nba.news import NewsItem, NewsItemPlayer, NewsItemTeam
from cv_core.db.models.nba.news_claims import NewsClaim
from cv_core.db.models.nba.player_ownership import PlayerOwnership
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.player_injuries import PlayerInjury
from cv_core.db.models.nba.player_rolling_stats import PlayerRollingStats
from cv_core.db.models.nba.player_season_stats import PlayerSeasonStats
from db.models.nba.pipeline_batch import PipelineBatch
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from cv_core.db.models.nba.team_stats import TeamStats
from cv_core.db.models.nba.teams import NBATeam
from cv_core.db.models.lineup_snapshots import LineupSnapshot, LineupSnapshotPlayer
from cv_core.db.models.league_copies import LeagueCopy, LeagueCopyDay
from cv_core.db.models.leagues import League
from cv_core.db.models.notifications import NotificationLog, NotificationPreference, NotificationTeamPreference
from cv_core.db.models.pipeline_run import PipelineRun
from cv_core.db.models.guests import Guest
from cv_core.db.models.provider_connections import ProviderConnection
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User

from tests import metric_tables as metric_tables_module


INTEGRATION_MODELS = [
    PipelineRun,
    PipelineBatch,
    NBATeam,
    Player,
    # Player.in_play() reads it: a profile is what makes a player current.
    PlayerProfile,
    Game,
    PlayerGameStats,
    PlayerSeasonStats,
    PlayerRollingStats,
    # Read by the consistency checks (services/consistency_checks.py).
    TeamStats,
    LivePlayerStats,
    # Read with live_player_stats to tell a settled game (tests/integration/test_live_stats_settled.py).
    LiveGameScoreSnapshot,
    # Written by the lineup_snapshots pipeline's store (tests/integration/test_lineup_snapshot_store.py).
    LineupSnapshot,
    LineupSnapshotPlayer,
    # Written by the availability pipeline, and by live-stats' hand-off to it
    # (tests/integration/test_availability_writes.py). A report may cite a news item.
    NewsItem,
    # Written by the news feed with the items (tests/integration/test_news_feed_store.py),
    # which reads player_ownership for its watch set.
    NewsItemPlayer,
    NewsItemTeam,
    # What the news-claims reader stores of each item it asked about
    # (tests/integration/test_news_claims_pipeline.py).
    NewsClaim,
    PlayerOwnership,
    AvailabilityReport,
    PlayerAvailability,
    PlayerInjury,
    # Every play of a game, and how far each game has been read (tests/integration/test_game_plays.py).
    GamePlayFeed,
    GamePlay,
    # What the engine built a morning from, stored with its rows (tests/integration/test_live_projection_pipeline.py).
    MorningInputs,
    # The NBA's own reports, an evening at a time (tests/integration/test_injury_report_history_pipeline.py).
    InjuryReport,
    InjuryReportLine,
    # The leagues of the accounts' teams, and our copy of each: read whenever the flows' timers are
    # (tests/integration/test_league_copy.py, test_calendar_flow.py). A guest is a user with a row in Guest.
    User,
    Guest,
    ProviderConnection,
    League,
    Team,
    LeagueCopy,
    LeagueCopyDay,
    # What is switched on for each account and team: the data checks ask it too (services/data_quality_service.py)
    NotificationPreference,
    NotificationTeamPreference,
]


@pytest.fixture(scope="session")
def integration_db():
    """Create schemas/tables for integration tests against Postgres."""
    try:
        db.connect(reuse_if_open=True)
    except OperationalError as exc:
        pytest.skip(f"Integration DB unavailable: {exc}")

    db.execute_sql("CREATE SCHEMA IF NOT EXISTS nba;")
    db.execute_sql("CREATE SCHEMA IF NOT EXISTS usr;")
    db.create_tables(INTEGRATION_MODELS, safe=True)

    # Ensure required dimension values are present for FK constraints.
    NBATeam.seed_teams()

    yield db

    if not db.is_closed():
        db.close()


@pytest.fixture
def metric_tables(integration_db):
    """The metrics proxy's tables, empty."""
    metric_tables_module.drop_metric_tables()
    db.execute_sql(metric_tables_module.TABLES)
    yield
    metric_tables_module.drop_metric_tables()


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


@pytest.fixture(scope="session")
def adjustments_table(integration_db):
    """nba.projection_adjustments as the backend's migrations 0027 and 0052 leave it:
    the model's columns, a self-reference checked at commit, and one live row per
    player per season per scope. The local database outlives a test run, so a table
    left by an older checkout is rebuilt when it lacks the model's columns."""
    from cv_core.db.models.nba import ProjectionAdjustment

    have = {
        name for (name,) in db.execute_sql(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'nba' AND table_name = 'projection_adjustments'"
        ).fetchall()
    }
    if have and not {f.column_name for f in ProjectionAdjustment._meta.sorted_fields} <= have:
        db.execute_sql("DROP TABLE nba.projection_adjustments CASCADE")
    db.create_tables([ProjectionAdjustment], safe=True)
    db.execute_sql("""
        DO $$ BEGIN
            ALTER TABLE nba.projection_adjustments
                ALTER CONSTRAINT projection_adjustments_superseded_by_fkey DEFERRABLE INITIALLY DEFERRED;
        EXCEPTION WHEN undefined_object THEN NULL; END $$;
        DROP INDEX IF EXISTS nba.projection_adjustments_active_uidx;
        CREATE UNIQUE INDEX IF NOT EXISTS projection_adjustments_active_scope_uidx
            ON nba.projection_adjustments (player_id, season, scope)
            WHERE superseded_by IS NULL AND retired_at IS NULL;
    """)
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
def emit_event(integration_db):
    """ops.emit_event as the backend's migration 0066 leaves it, or, on a database those migrations
    never ran on, a stand-in with its signature that writes what it is given to ops.events (the real
    body, its dedupe and its NOTIFY are tested in the backend). Only what the test made is removed."""
    (real,), = db.execute_sql("SELECT to_regprocedure('ops.emit_event(text,jsonb)') IS NOT NULL").fetchall()
    if real:
        (last,), = db.execute_sql("SELECT COALESCE(max(id), 0) FROM ops.events").fetchall()
        yield
        db.execute_sql("DELETE FROM ops.events WHERE id > %s AND kind = 'verdict.reaction'", (last,))
        return
    (had_schema,), = db.execute_sql("SELECT to_regnamespace('ops') IS NOT NULL").fetchall()
    db.execute_sql("""
        CREATE SCHEMA IF NOT EXISTS ops;
        CREATE TABLE ops.events (
            id bigserial PRIMARY KEY, kind text NOT NULL, keys jsonb NOT NULL, at timestamptz DEFAULT now());
        CREATE FUNCTION ops.emit_event(p_kind text, p_keys jsonb) RETURNS bigint
        LANGUAGE sql AS $$ INSERT INTO ops.events (kind, keys) VALUES (p_kind, p_keys) RETURNING id $$;
    """)
    yield
    if had_schema:
        db.execute_sql("DROP FUNCTION ops.emit_event(text, jsonb); DROP TABLE ops.events")
    else:
        db.execute_sql("DROP SCHEMA ops CASCADE")


class Teams:
    """The accounts' teams: what is switched on for each, and whom Dime has on a roster."""

    def add(self, team_id: int, *, account: dict | None = None, provider: str = "espn", **own) -> int:
        """A team with an account of its own. `account` and `own` are the notification settings of the two."""
        User.insert(user_id=team_id, email=f"{team_id}@example.com").execute()
        Team.insert(team_id=team_id, user_id=team_id, team_identifier=str(team_id),
                    league_info=json.dumps({"provider": provider})).execute()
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


# usr.autopilot, usr.autopilot_rosters and the two reads of them, as the backend's migrations 0042, 0044, 0075
# and 0083 leave them, for a database those migrations never ran on (their own tests are the backend's)
DIME_TEAMS_SQL = """
    CREATE TABLE IF NOT EXISTS usr.autopilot (
        team_id integer PRIMARY KEY REFERENCES usr.teams (team_id) ON DELETE CASCADE,
        user_id integer NOT NULL REFERENCES usr.users (user_id) ON DELETE CASCADE,
        paused_at timestamptz, paused_by text,
        ai_rows text[] NOT NULL DEFAULT '{}', autopilot boolean NOT NULL DEFAULT false);
    CREATE TABLE IF NOT EXISTS usr.autopilot_rosters (
        team_id integer NOT NULL REFERENCES usr.teams (team_id) ON DELETE CASCADE,
        player_id integer NOT NULL, PRIMARY KEY (team_id, player_id));
    CREATE FUNCTION usr.dime_teams_of_players(players integer[]) RETURNS TABLE (team_id integer, player_id integer)
    LANGUAGE sql STABLE AS $$
        SELECT r.team_id, r.player_id
          FROM usr.autopilot_rosters r
          JOIN usr.autopilot a ON a.team_id = r.team_id
          JOIN usr.teams t ON t.team_id = a.team_id AND t.user_id = a.user_id
         WHERE r.player_id = ANY ($1) AND a.paused_at IS NULL AND (a.autopilot OR 'late_scratch' = ANY (a.ai_rows))
         ORDER BY 1, 2
    $$;
    CREATE FUNCTION usr.dime_teams_of_news(items bigint[]) RETURNS TABLE (team_id integer, news_item_id bigint)
    LANGUAGE sql STABLE AS $$
        SELECT DISTINCT h.team_id, i.id
          FROM nba.news_items i
          JOIN nba.news_item_players n ON n.news_item_id = i.id
          JOIN LATERAL usr.dime_teams_of_players(ARRAY[n.player_id]) h ON true
         WHERE i.id = ANY ($1) AND i.kind IN ('injury', 'availability', 'lineup', 'transaction')
           AND i.published_at >= now() - interval '3 hours'
         ORDER BY 1, 2
    $$;
"""


@pytest.fixture
def teams(integration_db):
    """No team yet, and the tables that hold them."""
    db.create_tables([NotificationLog], safe=True)
    (real,), = db.execute_sql("SELECT to_regprocedure('usr.dime_teams_of_news(bigint[])') IS NOT NULL").fetchall()
    if not real:
        db.execute_sql(DIME_TEAMS_SQL)
    db.execute_sql("TRUNCATE usr.users, usr.teams RESTART IDENTITY CASCADE")
    yield Teams()
    db.execute_sql("TRUNCATE usr.users, usr.teams RESTART IDENTITY CASCADE")


@pytest.fixture(autouse=True)
def clean_integration_tables(integration_db):
    """Reset mutable integration tables between tests."""
    db.execute_sql(
        """
        TRUNCATE TABLE
          usr.lineup_snapshot_players,
          usr.lineup_snapshots,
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
