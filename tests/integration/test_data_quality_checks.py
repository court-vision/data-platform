"""
Data Quality Check Integration Tests

Exercises the structural and timing quality checks from DataQualityService
against controlled data states in the CI Postgres container. Verifies that
each check correctly detects violations and passes on clean data. The
consistency checks have their own file (test_consistency_checks.py); here
they only have to run clean.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

import pytest

from db.base import db
from cv_core.db.models.leagues import League
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.player_rolling_stats import PlayerRollingStats
from cv_core.db.models.nba.player_season_stats import PlayerSeasonStats
from cv_core.db.models.nba.players import Player
from cv_core.db.models.notifications import NotificationPreference, NotificationTeamPreference
from cv_core.db.models.pipeline_run import PipelineRun
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User
from pipelines import PIPELINE_REGISTRY
from services.consistency_checks import CONSISTENCY_CHECKS, LAST_DUE_NIGHT_SQL
from services.data_quality_service import TIMING_CHECKS, DataQualityService, SQLQualityCheck


@pytest.fixture(scope="session", autouse=True)
def quality_tables(integration_db):
    """What the checks read beside this service's own tables."""
    # The backend's (migrations 0028, 0030 and 0055), as far as `scheduled_work_an_hour_overdue` reads them.
    db.execute_sql("""
        CREATE TABLE IF NOT EXISTS usr.scheduled_pickups (
            id serial PRIMARY KEY, status varchar(12) NOT NULL, not_before_at timestamptz NOT NULL,
            next_attempt_at timestamptz);
        CREATE TABLE IF NOT EXISTS usr.stream_lanes (
            id serial PRIMARY KEY, status varchar(8) NOT NULL, next_decision_at timestamptz);
        CREATE TABLE IF NOT EXISTS usr.ai_asks (
            id bigserial PRIMARY KEY, state text NOT NULL, due_at timestamptz NOT NULL);
    """)
    yield


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

NOW = "NOW()"

# 10 structural checks + the consistency checks + one timing check per
# registered pipeline that has a run to expect
TIMED_PIPELINES = [check.pipeline for check in TIMING_CHECKS]
EXPECTED_CHECK_COUNT = 10 + len(CONSISTENCY_CHECKS) + len(TIMED_PIPELINES)


def _seed_clean_data(game_date: date = date(2026, 2, 14)) -> None:
    """Seed a minimal valid dataset that passes all quality checks."""
    Game.create(
        game_id="0022500001",
        game_date=game_date,
        season="2025-26",
        home_team_id="GSW",
        away_team_id="LAL",
        status="final",
        home_score=120,
        away_score=115,
    )
    Player.create(id=201939, name="Stephen Curry", name_normalized="stephen curry")
    PlayerGameStats.create(
        player_id=201939,
        team_id="GSW",
        game_date=game_date,
        fpts=53,
        pts=30, reb=5, ast=6, stl=2, blk=0, tov=3,
        min=34,
        fgm=10, fga=20, fg3m=5, fg3a=12, ftm=5, fta=6,
    )
    PlayerSeasonStats.create(
        player_id=201939,
        team_id="GSW",
        as_of_date=game_date,
        season="2025-26",
        gp=1,
        fpts=53,
        pts=30, reb=5, ast=6, stl=2, blk=0, tov=3,
        min=34,
        fgm=10, fga=20, fg3m=5, fg3a=12, ftm=5, fta=6,
    )
    # Include fg_pct, fg3_pct, ft_pct — all NOT NULL
    PlayerRollingStats.create(
        player_id=201939,
        team_id="GSW",
        as_of_date=game_date,
        window_days=7,
        gp=3,
        fpts=45.0,
        pts=25.0, reb=5.0, ast=6.0, stl=2.0, blk=0.5, tov=2.5,
        min=34.0,
        fgm=10.0, fga=20.0, fg_pct=0.5000,
        fg3m=4.0, fg3a=10.0, fg3_pct=0.4000,
        ftm=4.0, fta=5.0, ft_pct=0.8000,
    )
    # Seed a successful run for every timed pipeline so timing checks pass.
    # Derived from the registry the same way the service builds its checks, so a
    # newly registered pipeline can't silently break the happy path.
    for pipeline_name in TIMED_PIPELINES:
        PipelineRun.create(
            pipeline_name=pipeline_name,
            started_at=datetime.utcnow(),
            completed_at=datetime.utcnow(),
            status="success",
            records_processed=1,
        )


def _run_single_check(service: DataQualityService, check_name: str) -> dict:
    """Run a single quality check and return its result dict."""
    _, (result,) = service.run_checks(check_names=[check_name], triggered_by="test")
    return result.as_dict()


# ---------------------------------------------------------------------------
# What the durable flows hold, by the rows
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestScheduledWorkOverdue:
    """`scheduled_work_an_hour_overdue`, one of each kind at a time."""

    @pytest.fixture(autouse=True)
    def rows(self, integration_db, quality_tables):
        db.execute_sql("DELETE FROM usr.scheduled_pickups; DELETE FROM usr.stream_lanes; DELETE FROM usr.ai_asks")
        yield
        db.execute_sql("DELETE FROM usr.scheduled_pickups; DELETE FROM usr.stream_lanes; DELETE FROM usr.ai_asks")

    def failures(self) -> int:
        return _run_single_check(DataQualityService(), "scheduled_work_an_hour_overdue")["failures"]

    def test_a_pickup_is_late_an_hour_after_the_later_of_its_times(self):
        db.execute_sql("""
            INSERT INTO usr.scheduled_pickups (status, not_before_at, next_attempt_at) VALUES
                ('pending', NOW() + INTERVAL '10 hours', NULL),
                ('pending', NOW() - INTERVAL '50 minutes', NULL),
                ('executed', NOW() - INTERVAL '10 hours', NULL),
                ('pending', NOW() - INTERVAL '10 hours', NOW() - INTERVAL '5 minutes')
        """)
        assert self.failures() == 0
        db.execute_sql("""
            INSERT INTO usr.scheduled_pickups (status, not_before_at, next_attempt_at) VALUES
                ('pending', NOW() - INTERVAL '61 minutes', NULL),
                ('pending', NOW() - INTERVAL '10 hours', NOW() - INTERVAL '90 minutes')
        """)
        assert self.failures() == 2

    def test_a_lane_and_an_ask_are_late_like_a_pickup(self):
        db.execute_sql("""
            INSERT INTO usr.stream_lanes (status, next_decision_at) VALUES
                ('active', NOW() - INTERVAL '5 minutes'), ('active', NULL), ('stopped', NOW() - INTERVAL '2 days');
            INSERT INTO usr.ai_asks (state, due_at) VALUES
                ('pending', NOW() + INTERVAL '1 day'), ('done', NOW() - INTERVAL '2 days');
        """)
        assert self.failures() == 0
        db.execute_sql("""
            INSERT INTO usr.stream_lanes (status, next_decision_at) VALUES ('active', NOW() - INTERVAL '2 hours');
            INSERT INTO usr.ai_asks (state, due_at) VALUES ('pending', NOW() - INTERVAL '2 hours');
        """)
        assert self.failures() == 2


# ---------------------------------------------------------------------------
# Happy path: all checks pass on clean data
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestQualityChecksHappyPath:
    """Every check passes when data is valid."""

    def test_all_checks_pass_on_clean_data(self, integration_db, quality_tables):
        _seed_clean_data()
        service = DataQualityService()
        run, _ = service.run_checks(triggered_by="test")

        assert run.status == "success"
        assert run.failed_checks == 0
        assert run.passed_checks == run.total_checks


# ---------------------------------------------------------------------------
# Individual check failure detection
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestNullCoreFieldsCheck:
    """player_game_stats_required_fields_not_null

    player_id has a NOT NULL DB constraint, so we test via team_id which is
    nullable by design (null=True for trades/unknown). The check catches any
    null in player_id OR game_date OR team_id.
    """

    def test_detects_null_team_id(self, integration_db, quality_tables):
        """A row with NULL team_id should trigger the null fields check."""
        Player.create(id=201939, name="Stephen Curry", name_normalized="stephen curry")
        # team_id is nullable (null=True in model), so this insert succeeds
        PlayerGameStats.create(
            player_id=201939,
            team_id=None,  # explicitly null — nullable FK
            game_date=date(2026, 2, 14),
            fpts=30,
            pts=20, reb=5, ast=5, stl=1, blk=0, tov=2,
            min=30,
            fgm=8, fga=16, fg3m=3, fg3a=8, ftm=3, fta=4,
        )

        service = DataQualityService()
        check = _run_single_check(service, "player_game_stats_required_fields_not_null")
        assert check["status"] == "failed"
        assert check["failures"] >= 1


@pytest.mark.integration
class TestNonNegativeMinutesCheck:
    """player_game_stats_non_negative_minutes"""

    def test_detects_negative_minutes(self, integration_db, quality_tables):
        Player.create(id=201939, name="Stephen Curry", name_normalized="stephen curry")
        # Use raw SQL to insert negative minutes — ORM would accept it since
        # IntegerField has no min-value constraint, but the quality check catches it.
        db.execute_sql(
            """
            INSERT INTO nba.player_game_stats
              (player_id, team_id, game_date, fpts, pts, reb, ast, stl, blk, tov, min,
               fgm, fga, fg3m, fg3a, ftm, fta, created_at, updated_at)
            VALUES (201939, 'GSW', '2026-02-14', 10, 10, 5, 3, 1, 0, 2, -5,
                    4, 10, 2, 5, 2, 3, NOW(), NOW())
            """
        )

        service = DataQualityService()
        check = _run_single_check(service, "player_game_stats_non_negative_minutes")
        assert check["status"] == "failed"
        assert check["failures"] >= 1


@pytest.mark.integration
class TestStalePipelineRunsCheck:
    """pipeline_runs_no_stale_running"""

    def test_detects_stale_running_pipeline(self, integration_db, quality_tables):
        """A pipeline stuck in 'running' for >6 hours should be flagged."""
        PipelineRun.create(
            pipeline_name="test_stale",
            started_at=datetime.utcnow() - timedelta(hours=7),
            status="running",
        )

        service = DataQualityService()
        check = _run_single_check(service, "pipeline_runs_no_stale_running")
        assert check["status"] == "failed"
        assert check["failures"] >= 1

    def test_recent_running_is_not_stale(self, integration_db, quality_tables):
        """A pipeline running for <6 hours should not be flagged."""
        PipelineRun.create(
            pipeline_name="test_recent",
            started_at=datetime.utcnow() - timedelta(hours=1),
            status="running",
        )

        service = DataQualityService()
        check = _run_single_check(service, "pipeline_runs_no_stale_running")
        assert check["status"] == "passed"


@pytest.mark.integration
class TestFreshnessCheck:
    """pipeline_runs_recent_success_freshness"""

    def test_detects_no_recent_success(self, integration_db, quality_tables):
        """No successful run in 36 hours should trigger failure."""
        PipelineRun.create(
            pipeline_name="old_run",
            started_at=datetime.utcnow() - timedelta(hours=48),
            completed_at=datetime.utcnow() - timedelta(hours=48),
            status="success",
            records_processed=10,
        )

        service = DataQualityService()
        check = _run_single_check(service, "pipeline_runs_recent_success_freshness")
        assert check["status"] == "failed"

    def test_recent_success_passes(self, integration_db, quality_tables):
        """A successful run within 36 hours should pass."""
        PipelineRun.create(
            pipeline_name="recent_run",
            started_at=datetime.utcnow() - timedelta(hours=1),
            completed_at=datetime.utcnow(),
            status="success",
            records_processed=10,
        )

        service = DataQualityService()
        check = _run_single_check(service, "pipeline_runs_recent_success_freshness")
        assert check["status"] == "passed"


@pytest.mark.integration
class TestTeamGameMatchCheck:
    """player_game_stats_team_has_matching_game"""

    def test_detects_orphan_game_stats(self, integration_db, quality_tables):
        """Game stats for a team/date with no matching game record."""
        Player.create(id=201939, name="Stephen Curry", name_normalized="stephen curry")
        # Stats on a date with no game record seeded for GSW
        PlayerGameStats.create(
            player_id=201939,
            team_id="GSW",
            game_date=date(2026, 3, 1),  # no Game row for this date
            fpts=30,
            pts=20, reb=5, ast=5, stl=1, blk=0, tov=2,
            min=30,
            fgm=8, fga=16, fg3m=3, fg3a=8, ftm=3, fta=4,
        )

        service = DataQualityService()
        check = _run_single_check(service, "player_game_stats_team_has_matching_game")
        assert check["status"] == "failed"
        assert check["failures"] >= 1


@pytest.mark.integration
class TestOrphanPlayersCheck:
    """player_season_stats_no_orphan_players

    The FK constraint (player_season_stats_player_id_fkey) normally prevents
    orphan rows from being inserted. This quality check is defense-in-depth for
    cases where orphans can be introduced outside the ORM: pg_restore, bulk COPY
    loads, or migration scripts that temporarily disable triggers.

    To test it we bypass FK enforcement with session_replication_role=replica,
    which is the same mechanism pg_restore uses.
    """

    def test_detects_orphan_season_stats(self, integration_db, quality_tables):
        """Season stats referencing a player_id not in the players table."""
        # Bypass FK enforcement for this insert — simulates a bulk load or restore
        db.execute_sql("SET session_replication_role = replica")
        try:
            db.execute_sql(
                """
                INSERT INTO nba.player_season_stats
                  (player_id, team_id, as_of_date, season, gp, fpts,
                   pts, reb, ast, stl, blk, tov, min,
                   fgm, fga, fg3m, fg3a, ftm, fta,
                   created_at, updated_at)
                VALUES (999999, 'GSW', '2026-02-14', '2025-26', 10, 500,
                        200, 50, 60, 20, 5, 30, 340,
                        80, 160, 30, 80, 40, 50,
                        NOW(), NOW())
                """
            )
        finally:
            db.execute_sql("SET session_replication_role = DEFAULT")

        service = DataQualityService()
        check = _run_single_check(service, "player_season_stats_no_orphan_players")
        assert check["status"] == "failed"
        assert check["failures"] >= 1


@pytest.mark.integration
class TestRollingStatsWindowCheck:
    """player_rolling_stats_window_allowed_values"""

    def test_detects_invalid_window_days(self, integration_db, quality_tables):
        """window_days=99 should be flagged as invalid."""
        Player.create(id=201939, name="Stephen Curry", name_normalized="stephen curry")
        db.execute_sql(
            """
            INSERT INTO nba.player_rolling_stats
              (player_id, team_id, as_of_date, window_days, gp, fpts,
               pts, reb, ast, stl, blk, tov, min,
               fgm, fga, fg_pct, fg3m, fg3a, fg3_pct, ftm, fta, ft_pct,
               created_at, updated_at)
            VALUES (201939, 'GSW', '2026-02-14', 99, 3, 45.0,
                    25.0, 5.0, 6.0, 2.0, 0.5, 2.5, 34.0,
                    10.0, 20.0, 0.5000, 4.0, 10.0, 0.4000, 4.0, 5.0, 0.8000,
                    NOW(), NOW())
            """
        )

        service = DataQualityService()
        check = _run_single_check(service, "player_rolling_stats_window_allowed_values")
        assert check["status"] == "failed"
        assert check["failures"] >= 1


@pytest.mark.integration
class TestStatRangesCheck:
    """player_game_stats_stat_ranges_valid"""

    def test_detects_made_greater_than_attempted(self, integration_db, quality_tables):
        """fgm > fga should be flagged as invalid."""
        Player.create(id=201939, name="Stephen Curry", name_normalized="stephen curry")
        db.execute_sql(
            """
            INSERT INTO nba.player_game_stats
              (player_id, team_id, game_date, fpts, pts, reb, ast, stl, blk, tov, min,
               fgm, fga, fg3m, fg3a, ftm, fta, created_at, updated_at)
            VALUES (201939, 'GSW', '2026-02-14', 30, 20, 5, 3, 1, 0, 2, 30,
                    15, 10, 3, 8, 2, 3, NOW(), NOW())
            """
        )

        service = DataQualityService()
        check = _run_single_check(service, "player_game_stats_stat_ranges_valid")
        assert check["status"] == "failed"
        assert check["failures"] >= 1

    def test_detects_negative_stat(self, integration_db, quality_tables):
        """A negative pts value should be flagged."""
        Player.create(id=201939, name="Stephen Curry", name_normalized="stephen curry")
        db.execute_sql(
            """
            INSERT INTO nba.player_game_stats
              (player_id, team_id, game_date, fpts, pts, reb, ast, stl, blk, tov, min,
               fgm, fga, fg3m, fg3a, ftm, fta, created_at, updated_at)
            VALUES (201939, 'GSW', '2026-02-14', -5, -5, 5, 3, 1, 0, 2, 30,
                    5, 10, 2, 8, 2, 3, NOW(), NOW())
            """
        )

        service = DataQualityService()
        check = _run_single_check(service, "player_game_stats_stat_ranges_valid")
        assert check["status"] == "failed"
        assert check["failures"] >= 1


@pytest.mark.integration
class TestSeasonTotalsCheck:
    """player_season_stats_totals_match_game_log"""

    def test_detects_large_discrepancy(self, integration_db, quality_tables):
        """Season pts deviating >50 from summed game log should be flagged."""
        Player.create(id=201939, name="Stephen Curry", name_normalized="stephen curry")
        # Seed 5 game stats totalling 150 pts
        for i in range(5):
            PlayerGameStats.create(
                player_id=201939,
                team_id="GSW",
                game_date=date(2026, 2, i + 1),
                fpts=30, pts=30, reb=5, ast=6, stl=2, blk=0, tov=3,
                min=34,
                fgm=10, fga=20, fg3m=5, fg3a=12, ftm=5, fta=6,
            )
        # Season stats claim 500 pts — 350 off from game log
        PlayerSeasonStats.create(
            player_id=201939,
            team_id="GSW",
            as_of_date=date(2026, 2, 14),
            season="2025-26",
            gp=5,
            fpts=2500,
            pts=500, reb=25, ast=30, stl=10, blk=5, tov=15,
            min=170,
            fgm=50, fga=100, fg3m=25, fg3a=60, ftm=25, fta=30,
        )

        service = DataQualityService()
        check = _run_single_check(service, "player_season_stats_totals_match_game_log")
        assert check["status"] == "failed"
        assert check["failures"] >= 1

    def test_passes_when_totals_match(self, integration_db, quality_tables):
        """Season pts matching game log sum should pass."""
        Player.create(id=201939, name="Stephen Curry", name_normalized="stephen curry")
        for i in range(5):
            PlayerGameStats.create(
                player_id=201939,
                team_id="GSW",
                game_date=date(2026, 2, i + 1),
                fpts=30, pts=30, reb=5, ast=6, stl=2, blk=0, tov=3,
                min=34,
                fgm=10, fga=20, fg3m=5, fg3a=12, ftm=5, fta=6,
            )
        PlayerSeasonStats.create(
            player_id=201939,
            team_id="GSW",
            as_of_date=date(2026, 2, 14),
            season="2025-26",
            gp=5,
            fpts=150,
            pts=150, reb=25, ast=30, stl=10, blk=0, tov=15,
            min=170,
            fgm=50, fga=100, fg3m=25, fg3a=60, ftm=25, fta=30,
        )

        service = DataQualityService()
        check = _run_single_check(service, "player_season_stats_totals_match_game_log")
        assert check["status"] == "passed"


@pytest.fixture
def a_team(integration_db):
    """Save a team with its owner's settings and its own (None: there is no row)."""
    users = []

    def save(*, account: dict | None, team: dict | None = None, provider: str = "espn") -> None:
        user = User.create(email="quality-check@example.com")
        users.append(user)
        league = League.create(provider=provider, sport="nba", provider_league_id="quality-check", season=2027, scoring_type="points")
        saved = Team.create(user_id=user, team_identifier="quality-check", league_info="{}", league=league)
        if account is not None:
            NotificationPreference.create(user=user, **account)
        if team is not None:
            NotificationTeamPreference.create(user=user, team_id=saved.team_id, **team)

    yield save
    for user in users:
        user.delete_instance()      # his team and settings go with him
    League.delete().where(League.provider_league_id == "quality-check").execute()


def _last_due_night() -> date:
    """The night the timing and consistency checks call due, as the database reckons it."""
    return db.execute_sql(f"SELECT {LAST_DUE_NIGHT_SQL}").fetchone()[0]


def _games_on(night: date) -> None:
    Game.create(
        game_id="0022500777", game_date=night, season="2025-26",
        home_team_id="GSW", away_team_id="LAL", status="final", home_score=120, away_score=115,
    )


def _ran(pipeline: str, started_at: datetime, status: str = "success") -> None:
    PipelineRun.create(
        pipeline_name=pipeline, started_at=started_at, completed_at=started_at,
        status=status, records_processed=10,
    )


def _eastern(night: date, hour: int) -> datetime:
    """An Eastern wall-clock hour on a date, as the naive UTC `started_at` holds."""
    import pytz

    local = pytz.timezone("America/New_York").localize(datetime.combine(night, datetime.min.time()))
    return (local + timedelta(hours=hour)).astimezone(pytz.utc).replace(tzinfo=None)


@pytest.mark.integration
class TestGameNightTimingChecks:
    """The pre-game, live and post-game batches: a run for the last night with games."""

    POST_GAME = "player_game_stats_ran_for_last_game_night"
    PRE_GAME = "daily_actions_ran_for_last_game_night"

    def test_a_night_without_games_expects_no_run(self, integration_db, quality_tables):
        """2026-11-27: Thanksgiving had no games, and every batch's check failed the day after."""
        _ran("player_game_stats", datetime.utcnow() - timedelta(hours=40))

        service = DataQualityService()
        assert _run_single_check(service, self.POST_GAME)["status"] == "passed"
        assert _run_single_check(service, self.PRE_GAME)["status"] == "passed"

    def test_a_game_night_nothing_ran_for_fails(self, integration_db, quality_tables):
        _games_on(_last_due_night())

        check = _run_single_check(DataQualityService(), self.POST_GAME)
        assert check["status"] == "failed"
        assert "no successful run for the last night with games" in check["message"]

    def test_a_run_after_the_nights_games_passes(self, integration_db, quality_tables):
        night = _last_due_night()
        _games_on(night)
        _ran("player_game_stats", _eastern(night, 25))   # 1 AM the next morning

        assert _run_single_check(DataQualityService(), self.POST_GAME)["status"] == "passed"

    def test_the_night_befores_run_does_not_count(self, integration_db, quality_tables):
        """Its last retry can come as late as 8:45 AM Eastern on the night's own date."""
        night = _last_due_night()
        _games_on(night)
        _ran("player_game_stats", _eastern(night, 8))

        assert _run_single_check(DataQualityService(), self.POST_GAME)["status"] == "failed"

    def test_a_failed_run_does_not_count(self, integration_db, quality_tables):
        night = _last_due_night()
        _games_on(night)
        _ran("player_game_stats", _eastern(night, 25), status="failed")

        assert _run_single_check(DataQualityService(), self.POST_GAME)["status"] == "failed"

    def test_a_pre_game_run_counts_from_the_morning_of_the_night(self, integration_db, quality_tables, a_team):
        """A noon tip opens the pre-game window at 9:30 AM; the day before's run is not this night's."""
        a_team(account={"daily_actions_level": "act"})
        night = _last_due_night()
        _games_on(night)
        service = DataQualityService()

        _ran("daily_actions", _eastern(night, -3))       # 9 PM the evening before
        assert _run_single_check(service, self.PRE_GAME)["status"] == "failed"

        _ran("daily_actions", _eastern(night, 10))       # 10 AM on the night's date
        assert _run_single_check(service, self.PRE_GAME)["status"] == "passed"

    @pytest.mark.parametrize("account, team, provider, expected", [
        ({"daily_actions_level": "off"}, None, "espn", "passed"),
        ({"daily_actions_level": "act"}, {"daily_actions_level": None}, "espn", "failed"),
        ({"daily_actions_level": "off"}, {"daily_actions_level": "act"}, "espn", "failed"),
        ({"daily_actions_level": "act"}, {"daily_actions_level": "notify"}, "espn", "passed"),
        ({"daily_actions_level": "act"}, None, "yahoo", "passed"),
    ])
    def test_daily_actions_are_expected_only_while_a_team_has_them_on(
        self, integration_db, quality_tables, a_team, account, team, provider, expected,
    ):
        """2026-12-26 to 28: nobody had them on, and the check warned every morning."""
        a_team(account=account, team=team, provider=provider)
        _games_on(_last_due_night())

        assert _run_single_check(DataQualityService(), self.PRE_GAME)["status"] == expected

    @pytest.mark.parametrize("account, team, expected", [
        ({"lineup_alerts_enabled": True}, None, "failed"),
        ({"lineup_alerts_enabled": True}, {"lineup_alerts_enabled": False}, "passed"),
        (None, None, "passed"),
    ])
    def test_and_so_are_lineup_alerts(self, integration_db, quality_tables, a_team, account, team, expected):
        a_team(account=account, team=team)
        _games_on(_last_due_night())

        assert _run_single_check(DataQualityService(), "lineup_alerts_ran_for_last_game_night")["status"] == expected


@pytest.mark.integration
class TestDailyTimingChecks:
    """Pipelines on a daily or faster cron job of their own."""

    CHECK = "news_feed_ran_within_24h"

    def test_timing_check_fails_when_pipeline_never_ran(self, integration_db, quality_tables):
        """A pipeline with no recent successful run should trigger the timing check."""
        assert _run_single_check(DataQualityService(), self.CHECK)["status"] == "failed"

    def test_timing_check_passes_when_pipeline_ran_recently(self, integration_db, quality_tables):
        """A pipeline that ran within 24 hours should pass."""
        _ran("news_feed", datetime.utcnow())

        assert _run_single_check(DataQualityService(), self.CHECK)["status"] == "passed"

    def test_timing_check_fails_when_only_old_run_exists(self, integration_db, quality_tables):
        """A successful run older than 24 hours should not satisfy the timing check."""
        _ran("news_feed", datetime.utcnow() - timedelta(hours=25))

        assert _run_single_check(DataQualityService(), self.CHECK)["status"] == "failed"

    @pytest.mark.parametrize("pipeline", ["season_history", "game_start_times"])
    def test_a_pipeline_with_no_run_to_expect_has_no_check(self, pipeline):
        """season_history is run by hand once a year, game_start_times weekly: a daily check failed them."""
        assert not [check for check in DataQualityService().checks() if check.pipeline == pipeline]


# ---------------------------------------------------------------------------
# Service-level tests
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestARunReadBack:
    """What the points of a run say, as the Quality pages read it."""

    MINUTES = "player_game_stats_non_negative_minutes"

    def test_every_check_of_a_run(self, proxy):
        _seed_clean_data()
        service = DataQualityService()
        run, results = service.run_checks(triggered_by="test")
        assert len(results) == EXPECTED_CHECK_COUNT

        stored = service.get_run(run.id)
        assert {check["check_name"]: check for check in stored["checks"]} == {
            result.check_name: result.as_dict() for result in results}
        assert (stored["status"], stored["total_checks"], stored["passed_checks"], stored["triggered_by"]) == (
            "success", EXPECTED_CHECK_COUNT, EXPECTED_CHECK_COUNT, "test")
        assert service.get_run("not-a-run") is None

    def test_a_failed_and_a_broken_one(self, proxy):
        _seed_clean_data()
        PlayerGameStats.update(min=-3).execute()
        service = DataQualityService()
        service._checks["broken"] = SQLQualityCheck("broken", "warning", "SELECT nothing FROM nowhere", "unused")
        run, results = service.run_checks([self.MINUTES, "broken"])

        stored = service.get_run(run.id)
        assert (stored["status"], stored["failed_checks"], stored["passed_checks"]) == ("failed", 2, 0)
        found = {check["check_name"]: (check["status"], check["failures"], check["severity"]) for check in stored["checks"]}
        assert found == {self.MINUTES: ("failed", results[0].failures, "critical"), "broken": ("error", 1, "warning")}
        assert service.results_for_runs([run.id]) == {self.MINUTES: {run.id: "failed"}, "broken": {run.id: "error"}}

    def test_the_newest_run_comes_first(self, proxy):
        _seed_clean_data()
        service = DataQualityService()
        first, _ = service.run_checks([self.MINUTES], triggered_by="test-1")
        second, _ = service.run_checks([self.MINUTES], triggered_by="test-2")
        assert [(run["run_id"], run["triggered_by"]) for run in service.list_runs(limit=10)] == [
            (second.id, "test-2"), (first.id, "test-1")]
        assert [run["run_id"] for run in service.list_runs(limit=1)] == [second.id]
