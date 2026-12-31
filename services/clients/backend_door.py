"""
The door to the backend: every question this platform asks it goes through `BackendDoor`.

    <method> {BACKEND_INTERNAL_URL}<the route's path>
    Authorization: Bearer <PIPELINE_API_TOKEN>      (the token both services share)
    X-Correlation-ID: <the triggering request's id, when there is one>

How a question is sent and its answer held to the backend's contract (`typestry.backend_jobs`) is
`services.clients.service_client`'s. What is the backend's own is its envelope: every answer is
`{status, message, data, error_code}`, and `data_of` takes the `data` out of it. Three clients are built
on this: `services.clients.backend_client` (a team's lineup and daily actions), `services.clients.analyst_client` (the
analyst's reads) and `services.clients.ai_spend_client` (the AI spend page).
"""

from __future__ import annotations

from typing import Any, Generic, Mapping, Optional, Self, TypeVar

import requests  # noqa: TID251 the backend's client
from typestry import Route
from typing_extensions import ReadOnly, TypedDict

from core.settings import settings as default_settings
from services.clients.service_client import NoAnswer, ServiceClient

NOT_CONFIGURED = "backend_not_configured"
MALFORMED = "malformed_response"

Data = TypeVar("Data")


class Envelope(TypedDict, Generic[Data]):
    """What every answer of the backend's is, whatever its `data`."""

    data: ReadOnly[Optional[Data]]


def data_of(answer: Envelope[Data]) -> Data:
    """What the backend answered. Raises `NoAnswer` on a 200 that holds nothing."""
    data = answer["data"]
    if data is None:
        raise NoAnswer(MALFORMED, 200, "the answer has no data")
    return data


class BackendDoor(ServiceClient):
    """Asks the backend's pipeline-token routes. Disabled when no base URL is configured."""

    log_name = "backend_door"

    @classmethod
    def from_settings(cls, settings: Any = default_settings) -> Self:
        """BACKEND_INTERNAL_URL + the shared pipeline token."""
        return cls(settings.backend_internal_url, settings.pipeline_api_token.get_secret_value())

    def _send(self, route: Route[Any, Any, Any], body: Any, timeout: float, correlation_id: Optional[str],
              query: Optional[Mapping[str, Any]] = None) -> bytes:
        if not self.enabled:
            raise NoAnswer(NOT_CONFIGURED)
        return super()._send(route, body, timeout, correlation_id, query)

    def _refused(self, response: requests.Response) -> NoAnswer:
        """A refusal, in the backend's own words: its envelope's message, or FastAPI's `detail`."""
        said, code = None, None
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if isinstance(payload, dict):
            said = payload.get("message") or payload.get("detail")
            if isinstance(said, list):          # a request it could not read: a list of what is wrong
                said = said[0].get("msg") if said and isinstance(said[0], dict) else None
            code = payload.get("error_code")
        status = response.status_code
        # A 401 is this platform's own fault: the token here is not the backend's
        return NoAnswer("unauthorized" if status == 401 else f"http_{status}", status,
                        self._excerpt(str(said or code or response.text)) or None,
                        code if isinstance(code, str) else None)
