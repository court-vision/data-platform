"""
Backend internal API client: the lineup-alerts and daily-actions pipelines' one call per team, put
through `services.backend_door` (what each takes and answers is the backend's contract,
`typestry.backend_jobs`).
(Until the trigger runner's step 3 the scheduled-pickups, dime-checkins and dime-asks pipelines
called the backend through here too; gofer's services call it for those now.)

`evaluate_lineup`: the backend owns the ESPN roster read, slot eligibility, game locks and the fill
planner; with `apply=true` it also writes the plan to ESPN. Every business result is a 200 whose
`data.outcome` says how it went, so this client only has to map transport problems:

- 404 `TEAM_NOT_FOUND`  -> `skipped` / `team_not_found` (nothing to retry)
- 401, any other status, an answer the contract doesn't have, timeout, connection error
                        -> `unavailable` (the pipeline records `failed` so the
                           next 15-minute poll retries; three or more in one run
                           raise the ops alert)

One request per call, **no retry**: the pipeline already re-polls, and an
`apply=true` call that timed out may have written to ESPN — the backend's
`already_applied_today` guard, not a client retry, is what makes that safe.
Runs in the pipeline thread (`BasePipeline.run` uses `asyncio.to_thread`), so
the synchronous `requests` call is fine here. The token is never logged.

`run_daily_actions`: one team's Daily actions at Act (the Week desk's IR moves and open-spot pickups,
never a drop). It reads the board and the free-agent pool again after every write, so it gets the
pickups read timeout (the longest a board-writing call takes). One request, no retry: the backend
re-reads the list before every write, so a call repeated after a lost answer finds what went already
done and answers `noop`.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import date
from typing import Any, Optional, Self

from typestry import backend_jobs

from core.settings import settings as default_settings
from services.backend_door import BackendDoor, data_of
from services.service_client import Call, NoAnswer

# Client-side outcome: the backend could not be asked (or did not answer usably).
OUTCOME_UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class TeamAnswer:
    """The backend's answer about one team on one NBA date (or why there is none)."""

    outcome: str
    reason: Optional[str]
    error: Optional[str] = None

    @classmethod
    def unavailable(cls, reason: str, error: Optional[str] = None) -> Self:
        return cls(outcome=OUTCOME_UNAVAILABLE, reason=reason, error=error)

    @classmethod
    def without(cls, none: NoAnswer) -> Self:
        if none.status_code == 404 and none.error_code == "TEAM_NOT_FOUND":
            return cls(outcome="skipped", reason="team_not_found", error=none.error)
        return cls.unavailable(none.reason, none.error)


@dataclass(frozen=True)
class LineupEvaluation(TeamAnswer):
    """How the look at one team's lineup went."""

    moves: list[backend_jobs.LineupMoveResult] = field(default_factory=list)
    unfilled: list[backend_jobs.LineupUnfilled] = field(default_factory=list)
    verified: Optional[bool] = None

    @classmethod
    def of(cls, data: backend_jobs.LineupEvaluationData) -> Self:
        return cls(outcome=data["outcome"], reason=data["reason"], moves=data["moves"], unfilled=data["unfilled"],
                   verified=data["verified"])


@dataclass(frozen=True)
class DailyActionsRun(TeamAnswer):
    """How one team's daily actions at Act went."""

    ir_moves: list[backend_jobs.LineupMoveResult] = field(default_factory=list)
    adds: list[backend_jobs.DailyActionsAdd] = field(default_factory=list)
    held: Optional[str] = None
    open_spots: int = 0
    first_game_time_et: Optional[str] = None

    def as_dict(self) -> dict:
        """As the email reads it (cv_core.notifications)."""
        return asdict(self)

    @classmethod
    def of(cls, data: backend_jobs.DailyActionsRunData) -> Self:
        return cls(outcome=data["outcome"], reason=data["reason"], ir_moves=data["ir_moves"], adds=data["adds"],
                   held=data["held"], open_spots=data["open_spots"], first_game_time_et=data["first_game_time_et"])


class BackendClient(BackendDoor):
    """The two pipelines' calls. Disabled when no base URL is configured."""

    log_name = "backend_client"

    def __init__(self, base_url: Optional[str], token: str, timeout_seconds: float,
                 pickups_timeout_seconds: Optional[float] = None):
        super().__init__(base_url, token)
        self._timeout = float(timeout_seconds)
        # Up to five board and free-agent reads and four writes, each verified: a read timeout of its own
        self._pickups_timeout = float(pickups_timeout_seconds or timeout_seconds)

    @classmethod
    def from_settings(cls, settings: Any = default_settings) -> Self:
        return cls(
            base_url=settings.backend_internal_url,
            token=settings.pipeline_api_token.get_secret_value(),
            timeout_seconds=settings.backend_timeout_seconds,
            pickups_timeout_seconds=getattr(settings, "pickups_backend_timeout_seconds", None),
        )

    @property
    def base_url(self) -> Optional[str]:
        return self._base_url or None

    def evaluate_lineup(self, *, team_id: int, user_id: int, nba_date: date, apply: bool,
                        correlation_id: Optional[str] = None) -> LineupEvaluation:
        """Ask the backend for `team_id`'s fill plan for `nba_date` (and to apply it when `apply`).

        Never raises: transport and protocol failures come back as `unavailable`.
        """
        body: backend_jobs.LineupEvaluateReq = {
            "team_id": team_id, "user_id": user_id, "nba_date": nba_date.isoformat(), "apply": bool(apply),
        }
        evaluation, call = self._put(
            LineupEvaluation, backend_jobs.EVALUATE_LINEUP, lambda: body,
            lambda answer: LineupEvaluation.of(data_of(answer)), self._timeout, correlation_id,
        )
        self._tell("backend_evaluate_lineup", evaluation, call, **body, moves=len(evaluation.moves))
        return evaluation

    def run_daily_actions(self, *, team_id: int, user_id: int, nba_date: date,
                          correlation_id: Optional[str] = None) -> DailyActionsRun:
        """Ask the backend to make `team_id`'s daily actions at Act for `nba_date`.

        Never raises: transport and protocol failures come back as `unavailable`.
        """
        body: backend_jobs.DailyActionsRunReq = {
            "team_id": int(team_id), "user_id": int(user_id), "nba_date": nba_date.isoformat(),
        }
        run, call = self._put(
            DailyActionsRun, backend_jobs.RUN_DAILY_ACTIONS, lambda: body,
            lambda answer: DailyActionsRun.of(data_of(answer)), self._pickups_timeout, correlation_id,
        )
        self._tell("backend_run_daily_actions", run, call, **body, ir_moves=len(run.ir_moves), adds=len(run.adds))
        return run

    def _tell(self, event: str, got: TeamAnswer, call: Call[Any], **fields: Any) -> None:
        """One question's log line."""
        log = self._log.warning if got.outcome == OUTCOME_UNAVAILABLE else self._log.info
        log(event, **fields, outcome=got.outcome, reason=got.reason, status_code=call.status_code,
            elapsed_ms=call.elapsed_ms, error=got.error)


def backend_client_from_settings(settings: Any = default_settings) -> BackendClient:
    """The client the pipelines use."""
    return BackendClient.from_settings(settings)
