"""
What a client of another of our services does the same way whichever service it is: a question goes
out as one request with the token the two share, and its answer is read by the service's contract.

What a question takes and what it answers is that contract, read from typestry (a type for each message
and a `Route` for each call, generated from the service's code). A type checker (pyright, in CI) holds
each body here to the message its route takes, and each read of an answer to the message it gives. At
run time `Route.read` holds the answer itself to it, strictly: a field missing, null or of another type
is no answer. So the clients built on this check only what a contract can't say.

Each question is asked once, with no retry. The token is never logged: one that can't go in a header is
not sent, and it is cut out of whatever a failure quotes.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable, Generic, Mapping, Optional, Protocol, Self, TypeVar, overload

import requests
from typestry import Route

from cv_core.logging import get_logger

CONNECT_TIMEOUT_SECONDS = 5.0

_ERROR_EXCERPT_CHARS = 300

Takes = TypeVar("Takes")
Answers = TypeVar("Answers")
Query = TypeVar("Query")


class NoAnswer(Exception):
    """Why a question has no answer, or why what came back is not the answer to it."""

    def __init__(self, reason: str, status_code: Optional[int] = None, error: Optional[str] = None,
                 error_code: Optional[str] = None):
        super().__init__(reason)
        self.reason = reason
        self.status_code = status_code
        self.error = error              # what the failure said
        self.error_code = error_code    # the service's own name for it, when it gave one


class Told(Protocol):
    """What a caller is told of a question it put: made from the answer, or from there being none."""

    @classmethod
    def without(cls, none: NoAnswer) -> Self: ...


Got = TypeVar("Got", bound=Told)


@dataclass(frozen=True)
class Call(Generic[Answers]):
    """How one question went, for its log line."""

    answer: Optional[Answers]           # as it was read, whatever was made of it
    status_code: Optional[int]
    elapsed_ms: int
    error: Optional[str]                # what the failure said


def excerpt(text: Optional[str], token: str = "") -> str:
    """The start of what a failure said, for the log, with the token cut out wherever it is quoted."""
    text = (text or "").strip()
    if token.strip():
        text = text.replace(token.strip(), "[token]")
    return text if len(text) <= _ERROR_EXCERPT_CHARS else text[: _ERROR_EXCERPT_CHARS - 1] + "…"


def _unsendable(token: str) -> bool:
    """A token no header can carry: one with a line break in it, or a character outside Latin-1.
    The libraries refuse such a header by quoting it, token and all, and not always with an
    error of their own, so it is refused here and never handed to them."""
    try:
        token.encode("latin-1")
    except UnicodeEncodeError:
        return True
    return "\r" in token or "\n" in token


class ServiceClient:
    """Asks one service. Disabled when it has no address."""

    log_name = "service_client"
    reasons = ""            # what this service's reasons start with, so that a log says whose they are

    def __init__(self, base_url: Optional[str], token: Optional[str]):
        self._base_url = (base_url or "").strip().rstrip("/")
        self._token = token or ""
        self._log = get_logger(self.log_name)

    @property
    def enabled(self) -> bool:
        return bool(self._base_url)

    @overload
    def ask(self, route: Route[Takes, Answers], body: Takes, timeout: float,
            correlation_id: Optional[str] = None) -> Answers: ...

    @overload
    def ask(self, route: Route[Takes, Answers, Query], body: Takes, timeout: float,
            correlation_id: Optional[str] = None, *, query: Query) -> Answers: ...

    def ask(self, route: Route[Any, Any, Any], body: Any, timeout: float, correlation_id: Optional[str] = None,
            *, query: Any = None) -> Any:
        """One question's answer, checked against the contract. Raises `NoAnswer`."""
        content = self._send(route, body, timeout, correlation_id, query)
        try:
            return route.read(content)
        except ValueError as exc:
            raise NoAnswer(f"{self.reasons}malformed_response", 200, self._excerpt(str(exc))) from exc

    def _send(self, route: Route[Any, Any, Any], body: Any, timeout: float, correlation_id: Optional[str],
              query: Optional[Mapping[str, Any]] = None) -> bytes:
        """What the service sends back for one question."""
        if _unsendable(self._token):
            raise NoAnswer(f"{self.reasons}token_malformed")
        headers = {"Authorization": f"Bearer {self._token}", "Accept": "application/json"}
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id
        try:
            response = requests.request(route.method, f"{self._base_url}{route.path}", params=query, json=body,
                                        headers=headers, timeout=(CONNECT_TIMEOUT_SECONDS, timeout))
        except requests.Timeout as exc:
            raise NoAnswer(f"{self.reasons}timeout", error=self._excerpt(str(exc))) from exc
        except requests.RequestException as exc:
            raise NoAnswer(f"{self.reasons}{type(exc).__name__}", error=self._excerpt(str(exc))) from exc
        if response.status_code != 200:
            raise self._refused(response)
        return response.content

    def _refused(self, response: requests.Response) -> NoAnswer:
        """What an answer with any other status is."""
        return NoAnswer(f"{self.reasons}http_{response.status_code}", response.status_code, self._excerpt(response.text))

    def _excerpt(self, text: Optional[str]) -> str:
        return excerpt(text, self._token)

    def _put(self, kind: type[Got], route: Route[Takes, Answers], build: Callable[[], Takes],
             read: Callable[[Answers], Got], timeout: float, correlation_id: Optional[str]) -> tuple[Got, Call[Answers]]:
        """Put one question (`build` makes its body) and `read` what the caller gets from its
        answer. Never raises: with no answer, or one that `read` refuses, the caller gets the
        `kind` that says why, and so it does when this client has a bug."""
        started = time.monotonic()
        answer, status_code, error = None, None, None
        try:
            answer = self.ask(route, build(), timeout, correlation_id)
            status_code = 200
            got = read(answer)
        except NoAnswer as none:
            got, status_code, error = kind.without(none), none.status_code or status_code, none.error
        except Exception as exc:
            # logged by its type alone: what a library says of a request it refused can quote the header
            got = kind.without(NoAnswer(f"{self.reasons}{type(exc).__name__}"))
        return got, Call(answer, status_code, int((time.monotonic() - started) * 1000), error)
