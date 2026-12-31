"""
The door to the features service: every question this platform asks it goes
through `FeaturesClient`.

    POST {FEATURES_SERVER_ENDPOINT}<the route's path>
    Authorization: Bearer <FEATURES_TOKEN>      (the token the backend and gofer send it)

How a question is sent and its answer held to the service's contract
(`typestry.features`) is `services.clients.service_client`'s. The clients built on this
(`services.clients.engine_client`, `services.clients.valuation_client`, `services.facts.ledger_rebuild`)
check only what a contract can't say, such as an answer that is not about every
player asked for.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional, Self

from services.clients.service_client import Call, NoAnswer, ServiceClient

MALFORMED = "features_malformed_response"
NOT_CONFIGURED = "features_not_configured"


def malformed(why: str) -> NoAnswer:
    """An answer that is the shape promised and contradicts itself or the question."""
    return NoAnswer(MALFORMED, 200, why)


@dataclass(frozen=True)
class Outcome:
    """What a caller gets for a question: the answer (the fields a subclass adds), or why there is none."""

    available: bool
    reason: Optional[str] = None

    @classmethod
    def unavailable(cls, reason: str) -> Self:
        return cls(available=False, reason=reason)

    @classmethod
    def without(cls, none: NoAnswer) -> Self:
        return cls.unavailable(none.reason)


class FeaturesClient(ServiceClient):
    """Asks the features service. Disabled when it isn't configured."""

    log_name = "features_client"
    reasons = "features_"

    def __init__(self, features_url: Optional[str], features_token: Optional[str]):
        super().__init__(features_url, features_token)

    @classmethod
    def from_settings(cls, settings: Any) -> Self:
        """FEATURES_SERVER_ENDPOINT + FEATURES_TOKEN."""
        token = getattr(settings, "features_token", None)
        return cls(getattr(settings, "features_server_endpoint", None), token.get_secret_value() if token else None)

    @property
    def enabled(self) -> bool:
        """Whether the features service can be asked: its address and the shared token are set."""
        return bool(self._base_url and self._token)

    def _tell(self, event: str, got: Outcome, call: Call[Any], **fields: Any) -> None:
        """One question's log line."""
        log = self._log.info if got.available else self._log.warning
        log(event, **fields, available=got.available, reason=got.reason, status_code=call.status_code,
            elapsed_ms=call.elapsed_ms, error=call.error)
