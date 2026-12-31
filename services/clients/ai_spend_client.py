"""
Backend AI spend client: the AI spend page's three calls (the report, Anthropic's
bill beside the ledger, and a cap change), put through `services.clients.backend_door`
(what each takes and answers is the backend's contract, `typestry.backend_jobs`).

The backend owns the ledger, the caps and every model call; this platform shows
them and passes a cap change on. A refusal the backend can name (a 4xx with its
envelope) comes back as a `BackendRefused` carrying its status, code and message,
so the page says what the backend said; anything else (no backend configured, a
timeout, a 5xx, an answer the contract doesn't have) is a `BackendUnavailable`. One
request each, no retry. The token is never logged.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator, Optional

from typestry import Route, backend_jobs

from services.clients.backend_door import BackendDoor, data_of
from services.clients.service_client import NoAnswer

READ_TIMEOUT_SECONDS = 20.0


class BackendUnavailable(Exception):
    """The backend could not be asked, or did not answer sensibly."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class BackendRefused(Exception):
    """The backend refused the request and said why."""

    def __init__(self, status_code: int, message: str, error_code: Optional[str] = None):
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.error_code = error_code


class AiSpendClient(BackendDoor):
    """Asks the backend for the report and passes cap changes to it."""

    log_name = "ai_spend_client"

    @contextmanager
    def _asking(self, route: Route[Any, Any, Any]) -> Iterator[None]:
        """A question with no answer, as the page is told of it."""
        try:
            yield
        except NoAnswer as none:
            status = none.status_code or 0
            if 400 <= status < 500 and status != 401:
                raise BackendRefused(status, none.error or f"The backend refused it ({status})",
                                     none.error_code) from none
            self._log.warning("backend_ai_spend_unavailable", path=route.path, reason=none.reason, error=none.error)
            raise BackendUnavailable(none.reason) from none

    def report(self, days: int, correlation_id: Optional[str] = None) -> backend_jobs.AiSpendReport:
        """The backend's report over the last `days` UTC days."""
        with self._asking(backend_jobs.AI_SPEND):
            return data_of(self.ask(backend_jobs.AI_SPEND, None, READ_TIMEOUT_SECONDS, correlation_id,
                                    query={"days": days}))

    def bill(self, correlation_id: Optional[str] = None) -> backend_jobs.AiBill:
        """The backend's bill check: Anthropic's numbers for last month and this one beside the
        ledger's. The backend reads Anthropic (and keeps its answer a few minutes)."""
        with self._asking(backend_jobs.AI_BILL):
            return data_of(self.ask(backend_jobs.AI_BILL, None, READ_TIMEOUT_SECONDS, correlation_id))

    def set_cap(self, body: backend_jobs.AiCapReq, correlation_id: Optional[str] = None) -> backend_jobs.AiCapData:
        """Set or clear one cap; returns the cap as it now stands."""
        with self._asking(backend_jobs.AI_CAP):
            data = data_of(self.ask(backend_jobs.AI_CAP, body, READ_TIMEOUT_SECONDS, correlation_id))
        self._log.info("backend_ai_cap_set", **body)
        return data
