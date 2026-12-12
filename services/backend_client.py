"""
Backend internal API client — the lineup-alerts and daily-actions pipelines' one call per team and
the move-ledger pipeline's one call per night. (Until the trigger runner's step 3 the scheduled-pickups,
dime-checkins and dime-asks pipelines called the backend through here too; cron-runner calls those
backend routes itself now.)

    POST {BACKEND_INTERNAL_URL}/v1/internal/jobs/lineup/evaluate
    Authorization: Bearer <PIPELINE_API_TOKEN>      (the token both services share)
    X-Correlation-ID: <the triggering request's id, when there is one>
    {"team_id": int, "user_id": int, "nba_date": "YYYY-MM-DD", "apply": bool}

The backend owns the ESPN roster read, slot eligibility, game locks and the fill
planner; with `apply=true` it also writes the plan to ESPN. It answers a 200
envelope whose `data.outcome` is one of `planned | applied | noop | rejected |
failed | skipped` — every business result is a 200, so this client only has to
map transport problems:

- 404 `TEAM_NOT_FOUND`  -> `skipped` / `team_not_found` (nothing to retry)
- 401, any other status, malformed body, timeout, connection error
                        -> `unavailable` (the pipeline records `failed` so the
                           next 15-minute poll retries; three or more in one run
                           raise the ops alert)

One request per call, **no retry**: the pipeline already re-polls, and an
`apply=true` call that timed out may have written to ESPN — the backend's
`already_applied_today` guard, not a client retry, is what makes that safe.
Runs in the pipeline thread (`BasePipeline.run` uses `asyncio.to_thread`), so
the synchronous `requests` call is fine here. The token is never logged.

`run_ledger` is the second route, POST /v1/internal/jobs/ledger/run with `{}`: the backend
rebuilds the move ledger (usr.move_outcomes) of every league with a recent lineup
snapshot and answers one result per league. A rebuild replaces a league's rows
whole, so a lost answer is safe to repeat; still one request, no retry (the
post-game batch's next poll is the retry). It reads a season of snapshots per
league, so it has its own read timeout.

`run_daily_actions` is the third, POST /v1/internal/jobs/daily-actions/run with
`{"team_id", "user_id", "nba_date"}`: one team's Daily actions at Act (the Week desk's
IR moves and open-spot pickups, never a drop). It reads the board and the free-agent
pool again after every write, so it gets the pickups read timeout (the longest a
board-writing call takes). One request, no retry: the backend re-reads the list before
every write, so a call repeated after a lost answer finds what went already done and
answers `noop`.
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from datetime import date
from typing import Any, Optional

import requests

from core.logging import get_logger
from core.settings import settings as default_settings

EVALUATE_PATH = "/v1/internal/jobs/lineup/evaluate"
RUN_LEDGER_PATH = "/v1/internal/jobs/ledger/run"
RUN_DAILY_ACTIONS_PATH = "/v1/internal/jobs/daily-actions/run"
CONNECT_TIMEOUT_SECONDS = 5.0

# Outcomes the backend returns for a 200.
BACKEND_OUTCOMES = frozenset({"planned", "applied", "noop", "rejected", "failed", "skipped"})
# Client-side outcome: the backend could not be asked (or did not answer usably).
OUTCOME_UNAVAILABLE = "unavailable"
# Outcomes the backend returns for one team's daily actions.
DAILY_ACTIONS_OUTCOMES = frozenset({"applied", "noop", "skipped", "rejected", "failed"})

_ERROR_EXCERPT_CHARS = 300


@dataclass(frozen=True)
class LineupEvaluation:
    """The backend's answer for one team on one NBA date (or why there is none)."""

    outcome: str
    reason: Optional[str]
    moves: list[dict] = field(default_factory=list)
    unfilled: list[dict] = field(default_factory=list)
    verified: Optional[bool] = None
    scoring_period_id: Optional[int] = None
    nba_date: Optional[str] = None
    first_game_time_et: Optional[str] = None
    team_name: str = ""
    error: Optional[str] = None

    @classmethod
    def unavailable(cls, reason: str, error: Optional[str] = None) -> "LineupEvaluation":
        return cls(outcome=OUTCOME_UNAVAILABLE, reason=reason, error=error)

    @classmethod
    def from_payload(cls, data: Any) -> "LineupEvaluation":
        """Build from the envelope's `data`; anything malformed is `unavailable`."""
        if not isinstance(data, dict) or data.get("outcome") not in BACKEND_OUTCOMES:
            return cls.unavailable(
                reason="malformed_response",
                error=f"unexpected data: {_excerpt(repr(data))}",
            )
        return cls(
            outcome=data["outcome"],
            reason=data.get("reason"),
            moves=[m for m in (data.get("moves") or []) if isinstance(m, dict)],
            unfilled=[u for u in (data.get("unfilled") or []) if isinstance(u, dict)],
            verified=data.get("verified"),
            scoring_period_id=data.get("scoring_period_id"),
            nba_date=data.get("nba_date"),
            first_game_time_et=data.get("first_game_time_et"),
            team_name=data.get("team_name") or "",
        )


@dataclass(frozen=True)
class DailyActionsRun:
    """The backend's answer for one team's daily actions at Act (or why there is none)."""

    outcome: str
    reason: Optional[str]
    ir_moves: list[dict] = field(default_factory=list)
    adds: list[dict] = field(default_factory=list)
    held: Optional[str] = None
    open_spots: int = 0
    nba_date: Optional[str] = None
    first_game_time_et: Optional[str] = None
    team_name: str = ""
    error: Optional[str] = None

    def as_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def unavailable(cls, reason: str, error: Optional[str] = None) -> "DailyActionsRun":
        return cls(outcome=OUTCOME_UNAVAILABLE, reason=reason, error=error)

    @classmethod
    def from_payload(cls, data: Any) -> "DailyActionsRun":
        """Build from the envelope's `data`; anything malformed is `unavailable`."""
        if not isinstance(data, dict) or data.get("outcome") not in DAILY_ACTIONS_OUTCOMES:
            return cls.unavailable(reason="malformed_response", error=f"unexpected data: {_excerpt(repr(data))}")
        try:
            open_spots = int(data.get("open_spots") or 0)
        except (TypeError, ValueError):
            open_spots = 0
        return cls(
            outcome=data["outcome"],
            reason=data.get("reason"),
            ir_moves=[m for m in (data.get("ir_moves") or []) if isinstance(m, dict)],
            adds=[a for a in (data.get("adds") or []) if isinstance(a, dict)],
            held=data.get("held"),
            open_spots=open_spots,
            nba_date=data.get("nba_date"),
            first_game_time_et=data.get("first_game_time_et"),
            team_name=data.get("team_name") or "",
        )


def _excerpt(text: Optional[str]) -> str:
    text = (text or "").strip()
    return text if len(text) <= _ERROR_EXCERPT_CHARS else text[: _ERROR_EXCERPT_CHARS - 1] + "…"


@dataclass(frozen=True)
class LedgerLeague:
    """One league's rebuild: how many stored days it read and moves it found, by source."""

    provider_league_id: str
    season: int
    ok: bool
    days: int = 0
    moves: int = 0
    by_source: dict = field(default_factory=dict)
    error: Optional[str] = None

    @classmethod
    def from_payload(cls, item: Any) -> Optional["LedgerLeague"]:
        if not isinstance(item, dict) or not isinstance(item.get("ok"), bool):
            return None
        try:
            return cls(
                provider_league_id=str(item["provider_league_id"]),
                season=int(item["season"]),
                ok=item["ok"],
                days=int(item.get("days") or 0),
                moves=int(item.get("moves") or 0),
                by_source=item["by_source"] if isinstance(item.get("by_source"), dict) else {},
                error=item.get("error"),
            )
        except (KeyError, TypeError, ValueError):
            return None


@dataclass(frozen=True)
class LedgerRun:
    """The backend's answer to one ledger rebuild, or why there is none (`ok` False)."""

    ok: bool
    leagues: list[LedgerLeague] = field(default_factory=list)
    reason: Optional[str] = None
    error: Optional[str] = None

    @classmethod
    def unavailable(cls, reason: str, error: Optional[str] = None) -> "LedgerRun":
        return cls(ok=False, reason=reason, error=error)

    @classmethod
    def from_payload(cls, data: Any) -> "LedgerRun":
        if not isinstance(data, dict) or not isinstance(data.get("leagues"), list):
            return cls.unavailable(reason="malformed_response", error=f"unexpected data: {_excerpt(repr(data))}")
        leagues: list[LedgerLeague] = []
        for item in data["leagues"]:
            league = LedgerLeague.from_payload(item)
            if league is None:
                return cls.unavailable(reason="malformed_response", error=f"unexpected league: {_excerpt(repr(item))}")
            leagues.append(league)
        return cls(ok=True, leagues=leagues)


class BackendClient:
    """Talks to the backend's pipeline-token routes. Disabled when no base URL is configured."""

    def __init__(self, base_url: Optional[str], token: str, timeout_seconds: float,
                 pickups_timeout_seconds: Optional[float] = None, ledger_timeout_seconds: Optional[float] = None):
        self._base_url = (base_url or "").strip().rstrip("/")
        self._token = token
        self._timeout = (CONNECT_TIMEOUT_SECONDS, float(timeout_seconds))
        # A pickups tick is several ESPN round trips per row, so it gets its own read timeout.
        self._pickups_timeout = (CONNECT_TIMEOUT_SECONDS, float(pickups_timeout_seconds or timeout_seconds))
        # A ledger rebuild reads a season of snapshots and box scores per league.
        self._ledger_timeout = (CONNECT_TIMEOUT_SECONDS, float(ledger_timeout_seconds or timeout_seconds))
        self._log = get_logger("backend_client")

    @property
    def enabled(self) -> bool:
        return bool(self._base_url)

    @property
    def base_url(self) -> Optional[str]:
        return self._base_url or None

    def evaluate_lineup(
        self,
        *,
        team_id: int,
        user_id: int,
        nba_date: date,
        apply: bool,
        correlation_id: Optional[str] = None,
    ) -> LineupEvaluation:
        """Ask the backend for `team_id`'s fill plan for `nba_date` (and to apply it when `apply`).

        Never raises: transport and protocol failures come back as `unavailable`.
        """
        if not self.enabled:
            return LineupEvaluation.unavailable(reason="backend_not_configured")

        headers = {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/json",
        }
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id
        body = {
            "team_id": team_id,
            "user_id": user_id,
            "nba_date": nba_date.isoformat(),
            "apply": bool(apply),
        }

        started = time.monotonic()
        status_code: Optional[int] = None
        try:
            response = requests.post(
                f"{self._base_url}{EVALUATE_PATH}",
                json=body,
                headers=headers,
                timeout=self._timeout,
            )
            status_code = response.status_code
            evaluation = self._parse_response(response)
        except requests.Timeout as exc:
            evaluation = LineupEvaluation.unavailable(reason="timeout", error=_excerpt(str(exc)))
        except requests.RequestException as exc:
            evaluation = LineupEvaluation.unavailable(reason=type(exc).__name__, error=_excerpt(str(exc)))
        except Exception as exc:  # a client bug must degrade the team, not the run
            evaluation = LineupEvaluation.unavailable(reason=type(exc).__name__, error=_excerpt(str(exc)))

        elapsed_ms = int((time.monotonic() - started) * 1000)
        log = self._log.warning if evaluation.outcome == OUTCOME_UNAVAILABLE else self._log.info
        log(
            "backend_evaluate_lineup",
            team_id=team_id,
            user_id=user_id,
            nba_date=body["nba_date"],
            apply=body["apply"],
            outcome=evaluation.outcome,
            reason=evaluation.reason,
            status_code=status_code,
            elapsed_ms=elapsed_ms,
            moves=len(evaluation.moves),
            error=evaluation.error,
        )
        return evaluation

    def run_ledger(self, *, correlation_id: Optional[str] = None) -> LedgerRun:
        """Ask the backend to rebuild the move ledger of every active league.

        Never raises: transport and protocol failures come back as a run that is not `ok`.
        """
        if not self.enabled:
            return LedgerRun.unavailable(reason="backend_not_configured")

        headers = {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/json",
        }
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id

        started = time.monotonic()
        status_code: Optional[int] = None
        try:
            response = requests.post(
                f"{self._base_url}{RUN_LEDGER_PATH}",
                json={},
                headers=headers,
                timeout=self._ledger_timeout,
            )
            status_code = response.status_code
            run = self._parse_ledger_response(response)
        except requests.Timeout as exc:
            run = LedgerRun.unavailable(reason="timeout", error=_excerpt(str(exc)))
        except requests.RequestException as exc:
            run = LedgerRun.unavailable(reason=type(exc).__name__, error=_excerpt(str(exc)))
        except Exception as exc:  # a client bug must degrade the run, not raise
            run = LedgerRun.unavailable(reason=type(exc).__name__, error=_excerpt(str(exc)))

        elapsed_ms = int((time.monotonic() - started) * 1000)
        log = self._log.info if run.ok else self._log.warning
        log(
            "backend_run_ledger",
            ok=run.ok,
            leagues=len(run.leagues),
            failed=sum(1 for league in run.leagues if not league.ok),
            moves=sum(league.moves for league in run.leagues),
            reason=run.reason,
            status_code=status_code,
            elapsed_ms=elapsed_ms,
            error=run.error,
        )
        return run

    def run_daily_actions(
        self,
        *,
        team_id: int,
        user_id: int,
        nba_date: date,
        correlation_id: Optional[str] = None,
    ) -> DailyActionsRun:
        """Ask the backend to make `team_id`'s daily actions at Act for `nba_date`.

        Never raises: transport and protocol failures come back as `unavailable`.
        """
        if not self.enabled:
            return DailyActionsRun.unavailable(reason="backend_not_configured")
        body = {"team_id": int(team_id), "user_id": int(user_id), "nba_date": nba_date.isoformat()}
        headers = {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/json",
        }
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id

        started = time.monotonic()
        status_code: Optional[int] = None
        try:
            response = requests.post(
                f"{self._base_url}{RUN_DAILY_ACTIONS_PATH}",
                json=body,
                headers=headers,
                # Up to five board and free-agent reads and four writes, each verified: a pickups tick's timeout
                timeout=self._pickups_timeout,
            )
            status_code = response.status_code
            run = self._parse_daily_actions_response(response)
        except requests.Timeout as exc:
            run = DailyActionsRun.unavailable(reason="timeout", error=_excerpt(str(exc)))
        except requests.RequestException as exc:
            run = DailyActionsRun.unavailable(reason=type(exc).__name__, error=_excerpt(str(exc)))
        except Exception as exc:  # a client bug must degrade the team, not the run
            run = DailyActionsRun.unavailable(reason=type(exc).__name__, error=_excerpt(str(exc)))

        elapsed_ms = int((time.monotonic() - started) * 1000)
        log = self._log.warning if run.outcome == OUTCOME_UNAVAILABLE else self._log.info
        log(
            "backend_run_daily_actions",
            team_id=team_id,
            user_id=user_id,
            nba_date=body["nba_date"],
            outcome=run.outcome,
            reason=run.reason,
            status_code=status_code,
            elapsed_ms=elapsed_ms,
            ir_moves=len(run.ir_moves),
            adds=len(run.adds),
            error=run.error,
        )
        return run

    @staticmethod
    def _parse_daily_actions_response(response: requests.Response) -> DailyActionsRun:
        status = response.status_code
        try:
            payload = response.json()
        except ValueError:
            payload = None

        if status == 200:
            data = payload.get("data") if isinstance(payload, dict) else None
            return DailyActionsRun.from_payload(data)

        if status == 404 and isinstance(payload, dict) and payload.get("error_code") == "TEAM_NOT_FOUND":
            return DailyActionsRun(outcome="skipped", reason="team_not_found",
                                   error=_excerpt(str(payload.get("message") or "")) or None)

        if status == 401:
            detail = payload.get("detail") if isinstance(payload, dict) else None
            return DailyActionsRun.unavailable(reason="unauthorized", error=_excerpt(str(detail or response.text)))

        detail: Optional[str] = None
        if isinstance(payload, dict):
            detail = str(payload.get("message") or payload.get("detail") or payload.get("error_code") or "")
        return DailyActionsRun.unavailable(reason=f"http_{status}", error=_excerpt(detail or response.text) or None)

    @staticmethod
    def _parse_ledger_response(response: requests.Response) -> LedgerRun:
        status = response.status_code
        try:
            payload = response.json()
        except ValueError:
            payload = None

        if status == 200:
            data = payload.get("data") if isinstance(payload, dict) else None
            return LedgerRun.from_payload(data)

        if status == 401:
            detail = payload.get("detail") if isinstance(payload, dict) else None
            return LedgerRun.unavailable(reason="unauthorized", error=_excerpt(str(detail or response.text)))

        detail: Optional[str] = None
        if isinstance(payload, dict):
            detail = str(payload.get("message") or payload.get("detail") or payload.get("error_code") or "")
        return LedgerRun.unavailable(reason=f"http_{status}", error=_excerpt(detail or response.text) or None)

    @staticmethod
    def _parse_response(response: requests.Response) -> LineupEvaluation:
        status = response.status_code
        try:
            payload = response.json()
        except ValueError:
            payload = None

        if status == 200:
            data = payload.get("data") if isinstance(payload, dict) else None
            return LineupEvaluation.from_payload(data)

        if status == 404 and isinstance(payload, dict) and payload.get("error_code") == "TEAM_NOT_FOUND":
            return LineupEvaluation(
                outcome="skipped",
                reason="team_not_found",
                error=_excerpt(str(payload.get("message") or "")) or None,
            )

        if status == 401:
            detail = payload.get("detail") if isinstance(payload, dict) else None
            return LineupEvaluation.unavailable(reason="unauthorized", error=_excerpt(str(detail or response.text)))

        detail: Optional[str] = None
        if isinstance(payload, dict):
            detail = str(payload.get("message") or payload.get("detail") or payload.get("error_code") or "")
        return LineupEvaluation.unavailable(
            reason=f"http_{status}",
            error=_excerpt(detail or response.text) or None,
        )


def backend_client_from_settings(settings: Any = default_settings) -> BackendClient:
    """The client the pipeline uses: BACKEND_INTERNAL_URL + the shared pipeline token."""
    return BackendClient(
        base_url=settings.backend_internal_url,
        token=settings.pipeline_api_token.get_secret_value(),
        timeout_seconds=settings.backend_timeout_seconds,
        pickups_timeout_seconds=getattr(settings, "pickups_backend_timeout_seconds", None),
        ledger_timeout_seconds=getattr(settings, "ledger_backend_timeout_seconds", None),
    )
