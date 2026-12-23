"""
The door to the features service: every question this platform asks it goes
through `FeaturesClient`.

    POST {FEATURES_SERVER_ENDPOINT}<the route's path>
    Authorization: Bearer <FEATURES_TOKEN>      (the token the backend and gofer send it)

What a question takes and what it answers is the service's own contract, read
from typestry (`typestry.features`: a type for each message and a `Route` for
each call, generated from the service's code). A type checker (pyright, in CI)
holds each body here to the message its route takes, and each read of an
answer to the message it gives. At run time `Route.read` holds the answer
itself to it, strictly: a field missing, null or of another type is no answer.
So the clients built on this (`services.engine_client`, `services.valuation_client`,
`services.ledger_rebuild`) check only what a contract can't say, such as an
answer that is not about every player asked for.

The token is never logged: one that can't go in a header is not sent, and it is
cut out of whatever a failure quotes.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable, Generic, Optional, Self, TypeVar

import requests
from typestry import Route

from cv_core.logging import get_logger

CONNECT_TIMEOUT_SECONDS = 5.0
MALFORMED = "features_malformed_response"
NOT_CONFIGURED = "features_not_configured"

_ERROR_EXCERPT_CHARS = 300

Takes = TypeVar("Takes")
Answers = TypeVar("Answers")


class NoAnswer(Exception):
    """Why a question has no answer, or why what came back is not the answer to it."""

    def __init__(self, reason: str, status_code: Optional[int] = None, error: Optional[str] = None):
        super().__init__(reason)
        self.reason = reason
        self.status_code = status_code
        self.error = error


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


Got = TypeVar("Got", bound=Outcome)


@dataclass(frozen=True)
class Call(Generic[Answers]):
    """How one question went, for its log line."""

    answer: Optional[Answers]           # as it was read, whatever was made of it
    status_code: Optional[int]
    elapsed_ms: int
    error: Optional[str]                # what the failure said


def _unsendable(token: str) -> bool:
    """A token no header can carry: one with a line break in it, or a character outside Latin-1.
    The libraries refuse such a header by quoting it, token and all, and not always with an
    error of their own, so it is refused here and never handed to them."""
    try:
        token.encode("latin-1")
    except UnicodeEncodeError:
        return True
    return "\r" in token or "\n" in token


class FeaturesClient:
    """Asks the features service. Disabled when it isn't configured."""

    log_name = "features_client"

    def __init__(self, features_url: Optional[str], features_token: Optional[str]):
        self._features_url = (features_url or "").strip().rstrip("/")
        self._features_token = features_token or ""
        self._log = get_logger(self.log_name)

    @classmethod
    def from_settings(cls, settings: Any) -> Self:
        """FEATURES_SERVER_ENDPOINT + FEATURES_TOKEN."""
        token = getattr(settings, "features_token", None)
        return cls(getattr(settings, "features_server_endpoint", None), token.get_secret_value() if token else None)

    @property
    def enabled(self) -> bool:
        """Whether the features service can be asked: its address and the shared token are set."""
        return bool(self._features_url and self._features_token)

    def ask(self, route: Route[Takes, Answers], body: Takes, timeout: float,
            correlation_id: Optional[str] = None) -> Answers:
        """One question's answer, checked against the contract. Raises `NoAnswer`."""
        content = self._send(route, body, timeout, correlation_id)
        try:
            return route.read(content)
        except ValueError as exc:
            raise NoAnswer(MALFORMED, 200, self._excerpt(str(exc))) from exc

    def _send(self, route: Route[Any, Any], body: Any, timeout: float, correlation_id: Optional[str]) -> bytes:
        """What the service sends back for one question."""
        if _unsendable(self._features_token):
            raise NoAnswer("features_token_malformed")
        headers = {"Authorization": f"Bearer {self._features_token}", "Accept": "application/json"}
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id
        try:
            response = requests.request(route.method, f"{self._features_url}{route.path}", json=body, headers=headers,
                                        timeout=(CONNECT_TIMEOUT_SECONDS, timeout))
        except requests.Timeout as exc:
            raise NoAnswer("features_timeout", error=self._excerpt(str(exc))) from exc
        except requests.RequestException as exc:
            raise NoAnswer(f"features_{type(exc).__name__}", error=self._excerpt(str(exc))) from exc
        if response.status_code != 200:
            raise NoAnswer(f"features_http_{response.status_code}", response.status_code, self._excerpt(response.text))
        return response.content

    def _excerpt(self, text: Optional[str]) -> str:
        """The start of what a failure said, for the log, with the token cut out wherever it is quoted."""
        text = (text or "").strip()
        if self._features_token.strip():
            text = text.replace(self._features_token.strip(), "[token]")
        return text if len(text) <= _ERROR_EXCERPT_CHARS else text[: _ERROR_EXCERPT_CHARS - 1] + "…"

    def _put(self, kind: type[Got], route: Route[Takes, Answers], build: Callable[[], Takes],
             read: Callable[[Answers], Got], timeout: float, correlation_id: Optional[str]) -> tuple[Got, Call[Answers]]:
        """Put one question (`build` makes its body) and `read` what the caller gets from its
        answer. Never raises: with no answer, or one that `read` refuses, the caller gets a
        `kind` that is unavailable with the reason, and so it does when this client has a bug."""
        started = time.monotonic()
        answer, status_code, error = None, None, None
        try:
            answer = self.ask(route, build(), timeout, correlation_id)
            status_code = 200
            got = read(answer)
        except NoAnswer as none:
            got, status_code, error = kind.unavailable(none.reason), none.status_code or status_code, none.error
        except Exception as exc:
            # logged by its type alone: what a library says of a request it refused can quote the header
            got = kind.unavailable(f"features_{type(exc).__name__}")
        return got, Call(answer, status_code, int((time.monotonic() - started) * 1000), error)

    def _tell(self, event: str, got: Outcome, call: Call[Any], **fields: Any) -> None:
        """One question's log line."""
        log = self._log.info if got.available else self._log.warning
        log(event, **fields, available=got.available, reason=got.reason, status_code=call.status_code,
            elapsed_ms=call.elapsed_ms, error=call.error)
