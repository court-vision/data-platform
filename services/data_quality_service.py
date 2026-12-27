"""
Data Quality Service

Runs SQL-based data quality checks and stores run/check history.

Check groups:
  STRUCTURAL_CHECKS   — schema integrity, referential consistency, field validity
  CONSISTENCY_CHECKS  — one table held to account against another, on the nights
                        already due (services/consistency_checks.py)
  TIMING_CHECKS       — per pipeline, whether it ran when a run was due (generated from registry)

A failed check that knows how (`sample_sql`) keeps its first few offending rows
in `details`, beside the count.

Alerting (`quality_critical`): once a run is recorded, every critical check that
failed (or could not execute) posts one critical alert (services.alert_service:
a push to the owners), deduped per check for 24 h. The morning run gofer
starts (`triggered_by=gofer`, the data-quality job) also sends one
`quality_warnings` alert, a warning (an email to the owners), listing every
warning-severity check that failed; a run started by hand or from the
dashboard doesn't.
"""

from __future__ import annotations

import json
import time
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

from db.base import db
from db.models.data_quality_check import DataQualityCheck
from db.models.data_quality_run import DataQualityRun
from services.alert_service import AlertEvent, get_alert_service
from services.consistency_checks import CONSISTENCY_CHECKS, LAST_DUE_NIGHT_SQL
from services.quality_check import SQLQualityCheck

QUALITY_ALERT_DEDUPE = timedelta(hours=24)
# Who starts the morning run (gofer's data-quality job): only its runs send
# the morning's list of failed warning checks. The GitHub workflow said "schedule";
# gofer sends "cron-runner", its old name, until its rename deploys.
SCHEDULED_TRIGGERS = frozenset({"gofer", "cron-runner", "schedule"})
# The morning list: once a day, whatever reruns the morning brings.
QUALITY_WARNINGS_DEDUPE = timedelta(hours=20)


# ---------------------------------------------------------------------------
# Structural checks — schema integrity, referential consistency, field validity
# ---------------------------------------------------------------------------

STRUCTURAL_CHECKS: tuple[SQLQualityCheck, ...] = (
    SQLQualityCheck(
        name="player_game_stats_required_fields_not_null",
        severity="critical",
        table="nba.player_game_stats",
        sql="""
            SELECT COUNT(*)
            FROM nba.player_game_stats
            WHERE player_id IS NULL OR game_date IS NULL OR team_id IS NULL
        """,
        failure_message="player_game_stats contains null values in required fields",
    ),
    SQLQualityCheck(
        name="player_game_stats_non_negative_minutes",
        severity="critical",
        table="nba.player_game_stats",
        sql="""
            SELECT COUNT(*)
            FROM nba.player_game_stats
            WHERE min < 0
        """,
        failure_message="player_game_stats contains negative minutes",
    ),
    SQLQualityCheck(
        name="pipeline_runs_no_stale_running",
        severity="warning",
        table="nba.pipeline_runs",
        sql="""
            SELECT COUNT(*)
            FROM nba.pipeline_runs
            WHERE status = 'running'
              AND started_at < (NOW() - INTERVAL '6 hours')
        """,
        failure_message="stale running pipeline_run rows detected",
    ),
    SQLQualityCheck(
        name="pipeline_runs_recent_success_freshness",
        severity="warning",
        table="nba.pipeline_runs",
        sql="""
            SELECT
              CASE
                WHEN MAX(started_at) IS NULL THEN 1
                WHEN MAX(started_at) < (NOW() - INTERVAL '36 hours') THEN 1
                ELSE 0
              END
            FROM nba.pipeline_runs
            WHERE status = 'success'
        """,
        failure_message="no successful pipeline runs in the last 36 hours",
    ),
    SQLQualityCheck(
        name="player_game_stats_team_has_matching_game",
        severity="critical",
        table="nba.player_game_stats",
        sql="""
            SELECT COUNT(*)
            FROM nba.player_game_stats pgs
            LEFT JOIN nba.games g
              ON g.game_date = pgs.game_date
             AND (g.home_team_id = pgs.team_id OR g.away_team_id = pgs.team_id)
            WHERE g.game_id IS NULL
        """,
        failure_message="player_game_stats rows without matching game/team schedule entry",
    ),
    SQLQualityCheck(
        name="player_season_stats_no_orphan_players",
        severity="critical",
        table="nba.player_season_stats",
        sql="""
            SELECT COUNT(*)
            FROM nba.player_season_stats pss
            LEFT JOIN nba.players p ON p.id = pss.player_id
            WHERE p.id IS NULL
        """,
        failure_message="player_season_stats has orphan player references",
    ),
    SQLQualityCheck(
        name="player_rolling_stats_window_allowed_values",
        severity="critical",
        table="nba.player_rolling_stats",
        sql="""
            SELECT COUNT(*)
            FROM nba.player_rolling_stats
            WHERE window_days NOT IN (7, 14, 30)
        """,
        failure_message="player_rolling_stats contains unsupported window_days values",
    ),
    # What waits for a time is held by the durable flows (Restate), and its row says when it was due. One an
    # hour late either keeps failing or has nobody holding it (restarting the flows service sets every timer
    # from the rows again).
    SQLQualityCheck(
        name="scheduled_work_an_hour_overdue",
        severity="critical",
        table="usr.scheduled_pickups",
        sql="""
            SELECT
              (SELECT COUNT(*) FROM usr.scheduled_pickups
               WHERE status = 'pending'
                 AND GREATEST(not_before_at, COALESCE(next_attempt_at, not_before_at)) < NOW() - INTERVAL '1 hour')
            + (SELECT COUNT(*) FROM usr.stream_lanes
               WHERE status = 'active' AND next_decision_at < NOW() - INTERVAL '1 hour')
            + (SELECT COUNT(*) FROM usr.ai_asks
               WHERE state = 'pending' AND due_at < NOW() - INTERVAL '1 hour')
        """,
        failure_message="scheduled pickups, stream lanes or asks to Dime are over an hour past their time and still waiting",
    ),
    # Business correctness — stat values within realistic bounds
    SQLQualityCheck(
        name="player_game_stats_stat_ranges_valid",
        severity="critical",
        table="nba.player_game_stats",
        sql="""
            SELECT COUNT(*)
            FROM nba.player_game_stats
            WHERE pts < 0 OR reb < 0 OR ast < 0
               OR stl < 0 OR blk < 0 OR tov < 0
               OR fgm > fga OR fg3m > fg3a OR ftm > fta
               -- A real line passes 60 in a quadruple-overtime game, which
               -- the history since 2012-13 has; 80 is past any NBA game since 1951.
               OR min > 80
        """,
        failure_message="player_game_stats contains out-of-range values (negative stats, made > attempted, or minutes > 80)",
    ),
    # Business correctness — season totals should roughly match summed game log.
    # Tolerance of 50 pts handles mid-season corrections and data source lag.
    # Only applied to players with 5+ games to filter sparse/mid-season records.
    SQLQualityCheck(
        name="player_season_stats_totals_match_game_log",
        severity="warning",
        table="nba.player_season_stats",
        sql="""
            SELECT COUNT(*) FROM (
                WITH latest_season AS (
                    SELECT DISTINCT ON (player_id)
                        player_id,
                        pts,
                        gp,
                        season
                    FROM nba.player_season_stats
                    ORDER BY player_id, as_of_date DESC
                )
                SELECT
                    pss.player_id,
                    pss.pts      AS season_pts,
                    SUM(pgs.pts) AS game_log_pts
                FROM latest_season pss
                JOIN nba.player_game_stats pgs
                  ON pgs.player_id = pss.player_id
                 AND pgs.game_date >= (SPLIT_PART(pss.season, '-', 1) || '-10-01')::date
                 -- That season's fantasy rows only: the table also holds the
                 -- history and the playoffs since migration 0031.
                 AND (pgs.season = pss.season OR pgs.season IS NULL)
                 AND (pgs.season_type IN ('regular', 'cup_final') OR pgs.season_type IS NULL)
                GROUP BY pss.player_id, pss.pts, pss.gp
                HAVING pss.gp >= 5
                   AND ABS(pss.pts - SUM(pgs.pts)) > 50
            ) mismatches
        """,
        failure_message="player_season_stats totals deviate >50 pts from summed game log for players with 5+ games",
    ),
)


# ---------------------------------------------------------------------------
# Timing checks — did each pipeline run when a run was due
# Generated from the pipeline registry so they stay in sync automatically.
#
# What is due depends on what runs the pipeline (`timing_expectation`):
#
#   a run for the last game night   PRE_GAME, LIVE and POST_GAME. Their batches
#       run for a night with games and not otherwise, at an hour that follows
#       the tip times. Held to "within 24 hours" they fail after a day
#       without games (all of them on 2026-11-27, after Thanksgiving) and can
#       fail when one night's games tip later than the night before's.
#   a run in the last 24 hours      SCHEDULED pipelines on a daily or faster
#       cron job.
#   nothing                         a pipeline no cron job runs (season_history and
#       injury_report_history: by hand, once a year; model_refit and model_trial: when
#       the scored nights call for one, services/model_tuning.py), and the ones in
#       NO_DAILY_RUN.
#
# WARNING severity: a late or missing run is something to look at, and the
# tables it would have written are judged by their own checks.
# ---------------------------------------------------------------------------

# Scheduled, but with no run to expect on a given day.
#   game_start_times   weekly (gofer's schedule-sync job, Mondays)
#   news_claims        only when the news feed stores an item it reads (news.to_read),
#                      and never without an OpenRouter key
#   preseason_market,  only inside the Aug 15 - Oct 31 draft-prep window (the
#   cv_projection      calendar's preseason-market job)
#   playoff_bracket,   only on postseason mornings (the calendar's playoffs job),
#   game_history       and game_history by hand for history loads
# (Scheduled pickups, stream lanes and Dime's asks have no pipeline runs: the
# flows service calls the backend for them, and `scheduled_work_an_hour_overdue`
# says when one is left waiting.)
NO_DAILY_RUN: frozenset[str] = frozenset({
    "game_start_times", "news_claims", "preseason_market", "cv_projection", "playoff_bracket", "game_history",
})

GAME_NIGHT = "game_night"
DAILY = "daily"

# Where a game night's runs begin, Eastern, on the night's own date. Pre-game
# and live work starts with the NBA day (the earliest window opens 150 minutes
# before a noon tip). A post-game run for the night cannot start before its
# games do, and the night before's last retry is over by 9 AM.
_NIGHT_RUNS_FROM = {"pre_game": "06:00", "live": "06:00", "post_game": "12:00"}


def timing_expectation(config) -> str | None:
    """What a pipeline's timing check expects of it: GAME_NIGHT, DAILY or None (no check)."""
    if config.cron_job_name is None or config.name in NO_DAILY_RUN:
        return None
    return GAME_NIGHT if config.category.value in _NIGHT_RUNS_FROM else DAILY


def timing_check_name(config) -> str | None:
    """The name of a pipeline's timing check, or None when it has none."""
    return {
        GAME_NIGHT: f"{config.name}_ran_for_last_game_night",
        DAILY: f"{config.name}_ran_within_24h",
    }.get(timing_expectation(config))


def _build_timing_checks() -> tuple[SQLQualityCheck, ...]:
    """Generate one timing check per pipeline that has a run to expect."""
    # Import here to avoid circular imports at module load time.
    from pipelines import PIPELINE_REGISTRY

    checks = []
    for name, cls in PIPELINE_REGISTRY.items():
        expectation = timing_expectation(cls.config)
        if expectation is None:
            continue

        display_name = cls.config.display_name
        category = cls.config.category.value

        if expectation == GAME_NIGHT:
            # The last night whose batch is due, as the consistency checks have
            # it. No games that night: nothing was due, and the check passes.
            # `started_at` is UTC without a zone, so the night's start is taken
            # there from Eastern.
            sql = f"""
                SELECT CASE
                    WHEN NOT EXISTS (
                        SELECT 1 FROM nba.games
                        WHERE game_date = {LAST_DUE_NIGHT_SQL}
                    ) THEN 0
                    WHEN EXISTS (
                        SELECT 1 FROM nba.pipeline_runs
                        WHERE pipeline_name = '{name}'
                          AND status = 'success'
                          AND started_at >= (
                              (({LAST_DUE_NIGHT_SQL}) + TIME '{_NIGHT_RUNS_FROM[category]}')
                              AT TIME ZONE 'America/New_York'
                          ) AT TIME ZONE 'UTC'
                    ) THEN 0 ELSE 1 END
            """
            failure_message = (
                f"{display_name} ({category}) has no successful run for the last night with games"
            )
        else:
            sql = f"""
                SELECT CASE
                    WHEN EXISTS (
                        SELECT 1 FROM nba.pipeline_runs
                        WHERE pipeline_name = '{name}'
                          AND status = 'success'
                          AND started_at >= NOW() - INTERVAL '24 hours'
                    ) THEN 0 ELSE 1 END
            """
            failure_message = f"{display_name} ({category}) has not run successfully in the last 24 hours"

        checks.append(SQLQualityCheck(
            name=timing_check_name(cls.config),
            severity="warning",
            table="nba.pipeline_runs",
            group="timing",
            pipeline=name,
            sql=sql,
            failure_message=failure_message,
        ))

    return tuple(checks)


TIMING_CHECKS: tuple[SQLQualityCheck, ...] = _build_timing_checks()

# ---------------------------------------------------------------------------
# Combined check set — used by default when no check_names filter is applied
# ---------------------------------------------------------------------------

CORE_SQL_CHECKS: tuple[SQLQualityCheck, ...] = (
    STRUCTURAL_CHECKS + CONSISTENCY_CHECKS + TIMING_CHECKS
)


def _json_safe(value: Any) -> Any:
    """A sampled cell as something `json.dumps` takes."""
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    return str(value)


class DataQualityService:
    """Runs and retrieves SQL-backed quality checks."""

    def __init__(self) -> None:
        self._checks = {c.name: c for c in CORE_SQL_CHECKS}

    def list_available_checks(self) -> list[str]:
        return sorted(self._checks.keys())

    def checks(self) -> tuple[SQLQualityCheck, ...]:
        """Every check as defined, in catalogue order: structural, consistency, timing."""
        return CORE_SQL_CHECKS

    def run_checks(
        self,
        check_names: list[str] | None = None,
        triggered_by: str = "manual",
    ) -> DataQualityRun:
        if check_names:
            selected_checks = [self._checks[name] for name in check_names if name in self._checks]
        else:
            selected_checks = list(CORE_SQL_CHECKS)

        run = DataQualityRun.start_run(triggered_by=triggered_by)
        passed = 0
        failed = 0
        critical_failures: list[dict[str, Any]] = []
        warning_failures: list[dict[str, Any]] = []

        try:
            for check in selected_checks:
                start = time.perf_counter()
                check_status = "passed"
                failures = 0
                message = None
                details: dict[str, Any] | None = None

                try:
                    cursor = db.execute_sql(check.sql)
                    row = cursor.fetchone()
                    failures = self._coerce_failures(row[0] if row else 0)
                    if failures > 0:
                        check_status = "failed"
                        message = check.failure_message
                        details = {"failures": failures, **self._sample(check)}
                except Exception as exc:
                    check_status = "error"
                    failures = 1
                    message = f"check execution error: {exc}"
                    details = {"error": str(exc)}

                duration_ms = int((time.perf_counter() - start) * 1000)

                DataQualityCheck.create(
                    run_id=run.id,
                    check_name=check.name,
                    status=check_status,
                    severity=check.severity,
                    failures=failures,
                    message=message,
                    details_json=json.dumps(details) if details else None,
                    duration_ms=duration_ms,
                )

                if check_status == "passed":
                    passed += 1
                else:
                    failed += 1
                    failure = {
                        "name": check.name,
                        "status": check_status,
                        "failures": failures,
                        "message": message,
                    }
                    if check.severity == "critical":
                        critical_failures.append(failure)
                    else:
                        warning_failures.append(failure)

            run.mark_completed(
                total_checks=len(selected_checks),
                passed_checks=passed,
                failed_checks=failed,
            )
        except Exception as exc:
            run.mark_completed(
                total_checks=len(selected_checks),
                passed_checks=passed,
                failed_checks=failed + 1,
                error_message=str(exc),
            )

        self._alert_critical(run, critical_failures)
        if triggered_by in SCHEDULED_TRIGGERS:
            self._alert_warnings(run, warning_failures)
        return run

    @staticmethod
    def _sample(check: SQLQualityCheck) -> dict[str, Any]:
        """The first offending rows of a failed check, for its `details`.

        Never changes the verdict: the count already failed the check, so a
        sample that cannot be fetched is recorded as such and nothing more.
        """
        if not check.sample_sql:
            return {}
        try:
            cursor = db.execute_sql(check.sample_sql)
            columns = [column[0] for column in cursor.description]
            rows = [
                {name: _json_safe(value) for name, value in zip(columns, row)}
                for row in cursor.fetchall()
            ]
            return {"sample": rows}
        except Exception as exc:
            return {"sample_error": str(exc)}

    @staticmethod
    def _alert_critical(run: DataQualityRun, critical_failures: list[dict[str, Any]]) -> None:
        """One `quality_critical` alert per failed/errored critical check (never raises)."""
        alerts = get_alert_service()
        for failure in critical_failures:
            alerts.notify(AlertEvent(
                key=f"quality_critical:{failure['name']}",
                severity="critical",
                title=f"Data quality: {failure['name']}",
                body=failure["message"] or "critical check failed",
                fields={
                    "check": failure["name"],
                    "status": failure["status"],
                    "failures": failure["failures"],
                    "triggered_by": run.triggered_by,
                    "run_id": str(run.id),
                },
                dedupe=QUALITY_ALERT_DEDUPE,
            ))

    @staticmethod
    def _alert_warnings(run: DataQualityRun, warning_failures: list[dict[str, Any]]) -> None:
        """The morning's one `quality_warnings` alert (a warning: an email), listing each warning check
        that failed with what it says; nothing when none did (never raises)."""
        if not warning_failures:
            return
        count = len(warning_failures)
        lines = [f"{count} data check{'s' if count != 1 else ''} failed this morning:", ""]
        for failure in warning_failures:
            note = failure["message"] or failure["status"]
            lines.append(f"- {failure['name']} ({failure['failures']}): {note}")
        lines += ["", "Each one's offending rows are on the dashboard's Quality page."]
        get_alert_service().notify(AlertEvent(
            key="quality_warnings",
            severity="warning",
            title=f"{count} data check{'s' if count != 1 else ''} to look at",
            body="\n".join(lines),
            fields={"run_id": str(run.id), "triggered_by": run.triggered_by},
            dedupe=QUALITY_WARNINGS_DEDUPE,
        ))

    def list_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = (
            DataQualityRun.select()
            .order_by(DataQualityRun.started_at.desc())
            .limit(limit)
        )
        return [self._serialize_run(r) for r in rows]

    def results_for_runs(self, run_ids: list[str]) -> dict[str, dict[str, str]]:
        """check_name -> {run_id: status} across the given runs, in one query."""
        if not run_ids:
            return {}
        rows = (
            DataQualityCheck
            .select(DataQualityCheck.check_name, DataQualityCheck.run_id, DataQualityCheck.status)
            .where(DataQualityCheck.run_id.in_(run_ids))
            .tuples()
        )
        results: dict[str, dict[str, str]] = {}
        for check_name, run_id, status in rows:
            results.setdefault(check_name, {})[str(run_id)] = status
        return results

    def neighbours(self, run_id: str) -> tuple[str | None, str | None]:
        """(the run before, the run after) by start time: for stepping through runs."""
        run = DataQualityRun.get_or_none(DataQualityRun.id == run_id)
        if run is None:
            return None, None
        older = (
            DataQualityRun.select(DataQualityRun.id)
            .where(DataQualityRun.started_at < run.started_at)
            .order_by(DataQualityRun.started_at.desc())
            .first()
        )
        newer = (
            DataQualityRun.select(DataQualityRun.id)
            .where(DataQualityRun.started_at > run.started_at)
            .order_by(DataQualityRun.started_at.asc())
            .first()
        )
        return (str(older.id) if older else None, str(newer.id) if newer else None)

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        run = (
            DataQualityRun.select()
            .where(DataQualityRun.id == run_id)
            .first()
        )
        if run is None:
            return None

        checks = (
            DataQualityCheck.select()
            .where(DataQualityCheck.run_id == run.id)
            .order_by(DataQualityCheck.id.asc())
        )

        payload = self._serialize_run(run)
        payload["checks"] = [self._serialize_check(c) for c in checks]
        return payload

    @staticmethod
    def _serialize_run(run: DataQualityRun) -> dict[str, Any]:
        return {
            "run_id": str(run.id),
            "status": run.status,
            "started_at": run.started_at.isoformat(),
            "completed_at": run.completed_at.isoformat() if run.completed_at else None,
            "duration_seconds": run.duration_seconds,
            "total_checks": run.total_checks,
            "passed_checks": run.passed_checks,
            "failed_checks": run.failed_checks,
            "triggered_by": run.triggered_by,
            "error_message": run.error_message,
        }

    @staticmethod
    def _serialize_check(check: DataQualityCheck) -> dict[str, Any]:
        details = None
        if check.details_json:
            try:
                details = json.loads(check.details_json)
            except json.JSONDecodeError:
                details = {"raw": check.details_json}
        return {
            "check_name": check.check_name,
            "status": check.status,
            "severity": check.severity,
            "failures": check.failures,
            "message": check.message,
            "details": details,
            "duration_ms": check.duration_ms,
        }

    @staticmethod
    def _coerce_failures(value: Any) -> int:
        """Normalize SQL scalar output into an integer failure count."""
        if value is None:
            return 0
        if isinstance(value, bool):
            return 1 if value else 0
        try:
            return int(value)
        except (TypeError, ValueError):
            return 1
