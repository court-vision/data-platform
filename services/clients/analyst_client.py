"""
Backend analyst client: the analyst pipeline's one call per read, and the
month's spend for the digest (the Live rankings plan, step 4), put through
`services.clients.backend_door` (what each takes and answers is the backend's
contract, `typestry.backend_jobs`).

The backend owns the model call, the prompt and the spend ledger; this
platform owns the facts sent (`services.facts.analyst_inputs.packet`) and what is
done with the answer. Every business result is a 200 whose `data.outcome` says
how the read went: `read` (a proposal came back), `declined`, `malformed`,
`budget` (the month's budget for reads is used up: nothing was asked) or `off`
(the analyst is switched off). A provider failure is a 5xx.

Never raises: a transport or protocol problem comes back as `unavailable` with
the reason, the pipeline logs the read as failed, and the next run reads the
player again. One request per read, no retry here. A read that timed out may
still have been asked and paid for; the ledger on the backend is what counts
the cost. The token is never logged.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Optional, Self

from typestry import backend_jobs

from core.settings import settings as default_settings
from services.clients.backend_door import MALFORMED, BackendDoor, data_of
from services.clients.service_client import NoAnswer

# The backend gives the model 75 seconds for a read; this waits a little longer than that
READ_TIMEOUT_SECONDS = 95.0
SPEND_TIMEOUT_SECONDS = 15.0

UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class ReadResult:
    """How one read went, or why the backend could not be asked."""

    outcome: str                            # the backend's word for it (AnalystOutcome), or unavailable
    proposal: Optional[backend_jobs.AnalystProposal] = None
    detail: Optional[str] = None            # why an answer could not be read, or why there is none
    model: Optional[str] = None
    prompt_version: Optional[str] = None
    input_tokens: int = 0
    output_tokens: int = 0
    cost_micros: int = 0

    @classmethod
    def unavailable(cls, reason: str) -> Self:
        return cls(outcome=UNAVAILABLE, detail=reason)

    @classmethod
    def without(cls, none: NoAnswer) -> Self:
        return cls.unavailable(none.reason)

    @classmethod
    def of(cls, data: backend_jobs.AnalystReadData) -> Self:
        if data["outcome"] == "read" and data["proposal"] is None:
            raise NoAnswer(MALFORMED, 200, "a read with no proposal")
        found = cls(outcome=data["outcome"], proposal=data["proposal"], detail=data["detail"],
                    prompt_version=data["prompt_version"])
        usage = data["usage"]
        if usage is None:
            return found
        return replace(
            found, model=usage["model"],
            # Every token the call read, cached or not
            input_tokens=(usage["input_tokens"] + usage["cache_read_input_tokens"]
                          + usage["cache_creation_input_tokens"]),
            output_tokens=usage["output_tokens"], cost_micros=usage["cost_micros"],
        )


@dataclass(frozen=True)
class Month:
    """What the reads have spent this month and may, or why the backend could not say."""

    available: bool
    reason: Optional[str] = None
    enabled: bool = False
    spent_micros: int = 0
    cap_micros: int = 0
    read_max_micros: int = 0
    model: Optional[str] = None
    prompt_version: Optional[str] = None

    @classmethod
    def unavailable(cls, reason: str) -> Self:
        return cls(available=False, reason=reason)

    @classmethod
    def without(cls, none: NoAnswer) -> Self:
        return cls.unavailable(none.reason)

    @classmethod
    def of(cls, data: backend_jobs.AnalystSpendData) -> Self:
        return cls(
            available=True, enabled=data["enabled"], spent_micros=data["month_spent_micros"],
            cap_micros=data["month_cap_micros"], read_max_micros=data["read_max_micros"], model=data["model"],
            prompt_version=data["prompt_version"],
        )

    @property
    def room(self) -> bool:
        """Whether the month's budget can take one more read's ceiling."""
        return self.cap_micros - self.spent_micros >= max(self.read_max_micros, 1)


class AnalystClient(BackendDoor):
    """Asks the backend for reads. Disabled when no base URL is configured."""

    log_name = "analyst_client"

    def read(self, body: backend_jobs.AnalystReadReq, correlation_id: Optional[str] = None) -> ReadResult:
        """One read of the player `body` is about."""
        result, call = self._put(
            ReadResult, backend_jobs.ANALYST_READ, lambda: body, lambda answer: ReadResult.of(data_of(answer)),
            READ_TIMEOUT_SECONDS, correlation_id,
        )
        log = self._log.warning if result.outcome == UNAVAILABLE else self._log.info
        log(
            "backend_analyst_read",
            player_id=body["player_id"],
            outcome=result.outcome,
            detail=result.detail if result.outcome != "read" else None,
            status_code=call.status_code,
            cost_micros=result.cost_micros,
            elapsed_ms=call.elapsed_ms,
            error=call.error,
        )
        return result

    def month(self, correlation_id: Optional[str] = None) -> Month:
        """This month's spend on reads and the line's cap."""
        month, call = self._put(
            Month, backend_jobs.ANALYST_SPEND, lambda: None, lambda answer: Month.of(data_of(answer)),
            SPEND_TIMEOUT_SECONDS, correlation_id,
        )
        if not month.available:
            self._log.warning("backend_analyst_spend_unavailable", reason=month.reason, error=call.error)
        return month


def analyst_client_from_settings(settings: Any = default_settings) -> AnalystClient:
    """BACKEND_INTERNAL_URL + the shared pipeline token."""
    return AnalystClient.from_settings(settings)
