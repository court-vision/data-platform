"""
Data Quality Service

Runs SQL-based data quality checks, and reads back what they found.

Check groups:
  STRUCTURAL_CHECKS   — schema integrity, referential consistency, field validity
  CONSISTENCY_CHECKS  — one table held to account against another, on the nights
                        already due (services/consistency_checks.py)
  TIMING_CHECKS       — per pipeline, whether it ran when a run was due (generated from registry)

Each check of a run is a point of the metric `quality.check` in the metrics proxy (the repo
moxie), whose value is how many rows were wrong. A failed check that knows how (`sample_sql`)
sends its first few offending rows along, and the points of one run share the label `run`. A
critical check that fails, or that could not run, reaches the owners at once; a warning one is
in the morning's email. The dashboard's quality pages read the points, which are kept for 30
days. Running the checks only reads, so running them twice does no harm.

Until the pages have read the points for a week and the two agree, each run is also kept in the
tables that the points replace (`_keep_as_before`): nba.data_quality_runs and _checks.
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Optional

import metrics_client
from metrics_client import in_a_row, metric

from cv_core.db.models.nba.players import Player
from cv_core.logging import get_logger
from db.base import db
from db.models.data_quality_check import DataQualityCheck
from db.models.data_quality_run import DataQualityRun
from services.consistency_checks import CONSISTENCY_CHECKS, LAST_DUE_NIGHT_SQL
from services.quality_check import SQLQualityCheck

log = get_logger("data_quality")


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


QUALITY = metric(
    "quality.check", "A data check: how many rows were wrong", subject="check", unit="rows", alert=[
        in_a_row(1, subjects=[check.name for check in CORE_SQL_CHECKS if check.severity == "critical"], level="critical",
                 title="Stored data is wrong",
                 do="Open the newest run on the dashboard's Quality page: it says which rows, and which pipelines write that "
                    "table. What the app shows from it is wrong until they are put right."),
        in_a_row(1, level="warning", title="A data check failed",
                 do="Open the newest run on the dashboard's Quality page: it says which rows, and which pipelines write that "
                    "table. If the source has it right by now, run that pipeline again."),
    ])


def _json_safe(value: Any) -> Any:
    """A sampled cell as something `json.dumps` takes."""
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    return str(value)


@dataclass(frozen=True)
class CheckResult:
    """How one check of a run went."""

    check_name: str
    at: datetime
    status: str                     # passed, failed, or error: it could not run
    severity: str
    failures: int
    message: Optional[str]
    sample: Optional[list[dict[str, Any]]]
    duration_ms: int

    def as_dict(self) -> dict[str, Any]:
        details = None
        if self.status == "failed":
            details = {"failures": self.failures, **({"sample": self.sample} if self.sample else {})}
        return {
            "check_name": self.check_name,
            "status": self.status,
            "severity": self.severity,
            "failures": self.failures,
            "message": self.message,
            "details": details,
            "duration_ms": self.duration_ms,
        }


@dataclass(frozen=True)
class QualityRun:
    """One run of the checks, or of some of them."""

    id: str
    triggered_by: str
    started_at: datetime
    completed_at: datetime
    total_checks: int
    passed_checks: int

    @property
    def failed_checks(self) -> int:
        return self.total_checks - self.passed_checks

    @property
    def status(self) -> str:
        return "failed" if self.failed_checks else "success"

    @property
    def duration_seconds(self) -> float:
        return (self.completed_at - self.started_at).total_seconds()

    def as_dict(self, results: Optional[list[CheckResult]] = None) -> dict[str, Any]:
        run = {
            "run_id": self.id,
            "status": self.status,
            "started_at": self.started_at.isoformat(),
            "completed_at": self.completed_at.isoformat(),
            "duration_seconds": self.duration_seconds,
            "total_checks": self.total_checks,
            "passed_checks": self.passed_checks,
            "failed_checks": self.failed_checks,
            "triggered_by": self.triggered_by,
            "error_message": None,
        }
        return run if results is None else {**run, "checks": [result.as_dict() for result in results]}


_OF_THE_CHECKS = "FROM ops.metric_points WHERE service = 'data-platform' AND metric = 'quality.check'"
_RUNS_SQL = f"""
    SELECT labels->>'run', min(labels->>'by'), min(at),
           max(at + make_interval(secs => coalesce((detail->>'ms')::float8, 0) / 1000)),
           count(*), count(*) FILTER (WHERE outcome = 'ok')
    {_OF_THE_CHECKS}
    GROUP BY 1
    ORDER BY 3 DESC
    LIMIT %s
"""
_STATUS_SQL = "CASE WHEN outcome = 'ok' THEN 'passed' WHEN labels ? 'broke' THEN 'error' ELSE 'failed' END"
_RESULTS_SQL = f"SELECT subject, labels->>'run', {_STATUS_SQL} {_OF_THE_CHECKS} AND labels->>'run' = ANY(%s)"
_RUN_SQL = f"""
    SELECT subject, at, {_STATUS_SQL}, value, why, detail
    {_OF_THE_CHECKS} AND labels->>'run' = %s
    ORDER BY at, subject
"""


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
    ) -> tuple[QualityRun, list[CheckResult]]:
        """Runs them all, or those named, and sends what they found: it can be read back once this returns, or as soon as
        the metrics proxy answers again. A LookupError when none is named that there is."""
        if check_names:
            selected_checks = [self._checks[name] for name in check_names if name in self._checks]
            if not selected_checks:
                raise LookupError(f"there is no check named {' or '.join(check_names)}")
        else:
            selected_checks = list(CORE_SQL_CHECKS)

        run_id, started_at = str(uuid.uuid4()), datetime.now(timezone.utc)
        results = [self._run_check(check) for check in selected_checks]
        run = QualityRun(
            id=run_id, triggered_by=triggered_by, started_at=started_at, completed_at=datetime.now(timezone.utc),
            total_checks=len(results), passed_checks=sum(result.status == "passed" for result in results),
        )
        for result in results:
            self._record(run, result)
        if not metrics_client.flush(5):
            log.warning("quality_run_not_sent_yet", run_id=run_id)
        self._keep_as_before(run, results)
        return run, results

    def _run_check(self, check: SQLQualityCheck) -> CheckResult:
        at, start = datetime.now(timezone.utc), time.perf_counter()
        status, failures, message, sample = "passed", 0, None, None
        try:
            row = db.execute_sql(check.sql).fetchone()
            failures = self._coerce_failures(row[0] if row else 0)
            if failures > 0:
                status, message, sample = "failed", check.failure_message, self._sample(check)
        except Exception as exc:
            status, failures, message = "error", 1, f"the check itself broke: {type(exc).__name__}"
            log.error("quality_check_broke", check=check.name, error=str(exc))
        return CheckResult(check_name=check.name, at=at, status=status, severity=check.severity, failures=failures,
                           message=message, sample=sample, duration_ms=int((time.perf_counter() - start) * 1000))

    @staticmethod
    def _sample(check: SQLQualityCheck) -> Optional[list[dict[str, Any]]]:
        """The first offending rows of a failed check.

        Never changes the verdict: the count already failed the check, so one
        that cannot be fetched is logged and nothing more.
        """
        if not check.sample_sql:
            return None
        try:
            cursor = db.execute_sql(check.sample_sql)
            columns = [column[0] for column in cursor.description]
            return [{name: _json_safe(value) for name, value in zip(columns, row)} for row in cursor.fetchall()]
        except Exception as exc:
            log.warning("quality_sample_broke", check=check.name, error=str(exc))
            return None

    @staticmethod
    def _record(run: QualityRun, result: CheckResult) -> None:
        labels: dict[str, Any] = {"check": result.check_name, "run": run.id, "by": run.triggered_by}
        detail: dict[str, Any] = {"ms": result.duration_ms}
        if result.sample:       # a point holds ids: `_named` finds the names again
            detail["sample"] = [{name: cell for name, cell in row.items() if name != "player"} for row in result.sample]
        if result.status == "passed":
            QUALITY.ok(value=0, detail=detail, at=result.at, **labels)
        elif result.status == "failed":
            QUALITY.failed(result.message or "", value=result.failures, detail=detail, at=result.at, **labels)
        else:
            QUALITY.failed(result.message or "", detail=detail, at=result.at, broke="yes", **labels)

    @staticmethod
    def _keep_as_before(run: QualityRun, results: list[CheckResult]) -> None:
        """The same run in the two tables that the points replace, to hold one to the other for a week. Then this goes, with
        both models, and a migration of the backend's drops the tables."""
        def then(at: datetime) -> datetime:
            return at.astimezone(timezone.utc).replace(tzinfo=None)

        try:
            with db.atomic():
                DataQualityRun.create(
                    id=run.id, status=run.status, triggered_by=run.triggered_by, started_at=then(run.started_at),
                    completed_at=then(run.completed_at), total_checks=run.total_checks, passed_checks=run.passed_checks,
                    failed_checks=run.failed_checks)
                for result in results:
                    details = result.as_dict()["details"]
                    DataQualityCheck.create(
                        run_id=run.id, check_name=result.check_name, status=result.status, severity=result.severity,
                        failures=result.failures, message=result.message, duration_ms=result.duration_ms,
                        details_json=json.dumps(details) if details else None,
                        created_at=then(result.at + timedelta(milliseconds=result.duration_ms)))
        except Exception as exc:
            log.warning("quality_run_not_kept_as_before", run_id=run.id, error=str(exc))

    def list_runs(self, limit: int | None = 20) -> list[dict[str, Any]]:
        """The newest runs first, or every one there is."""
        return [run.as_dict() for run in self._runs(limit)]

    @staticmethod
    def _runs(limit: int | None) -> list[QualityRun]:
        return [QualityRun(*row) for row in db.execute_sql(_RUNS_SQL, (limit,)).fetchall()]

    def results_for_runs(self, run_ids: list[str]) -> dict[str, dict[str, str]]:
        """check_name -> {run_id: status} across the given runs, in one query."""
        if not run_ids:
            return {}
        results: dict[str, dict[str, str]] = {}
        for check_name, run_id, status in db.execute_sql(_RESULTS_SQL, (run_ids,)).fetchall():
            results.setdefault(check_name, {})[run_id] = status
        return results

    def neighbours(self, run_id: str) -> tuple[str | None, str | None]:
        """(the run before, the run after) by start time: for stepping through runs."""
        ids = [run.id for run in self._runs(None)]
        if run_id not in ids:
            return None, None
        at = ids.index(run_id)
        return (ids[at + 1] if at + 1 < len(ids) else None, ids[at - 1] if at else None)

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        run = next((run for run in self._runs(None) if run.id == run_id), None)
        if run is None:
            return None
        results = []
        for check_name, at, status, wrong, why, detail in db.execute_sql(_RUN_SQL, (run_id,)).fetchall():
            check, detail = self._checks.get(check_name), detail or {}
            results.append(CheckResult(
                check_name=check_name, at=at, status=status, severity=check.severity if check else "warning",
                failures=1 if wrong is None else int(wrong), message=why, sample=detail.get("sample"),
                duration_ms=int(detail.get("ms") or 0)))
        self._named([row for result in results for row in result.sample or []])
        return run.as_dict(results)

    @staticmethod
    def _named(rows: list[dict[str, Any]]) -> None:
        """Puts each player's name in his row, beside the id that the point has."""
        ids = {row["player_id"] for row in rows if row.get("player_id") is not None}
        names = dict(Player.select(Player.id, Player.name).where(Player.id.in_(ids)).tuples()) if ids else {}
        for row in rows:
            if (player := row.get("player_id")) in names:
                cells = [(name, cell) for name, cell in row.items() if name != "player_id"]
                row.clear()
                row.update([("player_id", player), ("player", names[player]), *cells])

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
