"""
Jev client: one request of typed questions about one piece of content, through
OpenRouter's Decisions API.

Jev is TypeSafe's "System One" decision model. It writes no text: a request
carries a `state` (the content) and named `questions`, each of a fixed type,
and every answer is a typed value with probabilities.

    POST https://openrouter.ai/api/alpha/decisions
    Authorization: Bearer <OPENROUTER_API_KEY>
    {"model": "typesafe/jev-1.14", "state": {...}, "questions": {"<name>": {"type", "instructions", "criteria"}}}

    200 {"id", "model", "provider",
         "answers": {"<name>": {"type": "noul", "noul": 0.96}
                              | {"type": "choice", "choice", "probabilities", "confidence"}
                              | {"type": "refusal"}},
         "usage": {"input_tokens", "output_tokens", "cost"}}

All the questions about one state go in one request; they are answered side by
side and cannot see each other. Input tokens are billed ($0.042 a million when
this was written) and output is free; `usage.cost` is what the request cost in
dollars, and is what the caller keeps. The response's `model` names the dated
snapshot that answered. The API is in alpha and its shape may change, so
nothing here trusts a field to be there: a body without answers is a failed
call with a reason, and the answers are read by the caller (it knows its
questions). Answers that come without a usable `usage.cost` are still answers,
and were still paid for: `cost_usd` is then None, never zero, and the caller
decides what an unpriced request counts as.

Never raises. A failed call comes back with `ok` false and why: `no_key`,
`timeout`, `unreachable`, `http_<status>` (401 a bad key, 402 no credits, 429
too many requests, 5xx the provider) or `malformed_response`. One request per
call and no retry here: the caller's next run asks again. The key is never
logged.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Any, Mapping, Optional

import requests

from cv_core.logging import get_logger
from core.settings import settings as default_settings

DECISIONS_URL = "https://openrouter.ai/api/alpha/decisions"
CONNECT_TIMEOUT_SECONDS = 5.0
READ_TIMEOUT_SECONDS = 20.0

_ERROR_EXCERPT_CHARS = 300


def _excerpt(text: Optional[str]) -> str:
    text = (text or "").strip()
    return text if len(text) <= _ERROR_EXCERPT_CHARS else text[: _ERROR_EXCERPT_CHARS - 1] + "…"


# The largest count nba.news_claims.input_tokens (an integer column) can hold
_MAX_TOKENS = 2_147_483_647


def _amount(value: Any) -> Optional[float]:
    """A count or a cost as given; None for anything that is not a finite number from 0 up."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:               # an integer no float can hold
        return None
    return number if math.isfinite(number) and number >= 0 else None


@dataclass(frozen=True)
class Decision:
    """One request's answers and what it cost, or why there are none."""

    ok: bool
    answers: Mapping[str, Any] = field(default_factory=dict)
    model: Optional[str] = None             # the dated snapshot that answered
    input_tokens: int = 0
    cost_usd: Optional[float] = None        # None: answers whose response did not say what they cost
    reason: Optional[str] = None            # why a failed call failed
    detail: Optional[str] = None            # the start of an error response's body
    status_code: Optional[int] = None

    @classmethod
    def failed(cls, reason: str, *, detail: Optional[str] = None, status_code: Optional[int] = None) -> "Decision":
        # Nothing was answered, so nothing is counted as spent
        return cls(ok=False, cost_usd=0.0, reason=reason, detail=detail, status_code=status_code)

    @classmethod
    def from_payload(cls, payload: Any, asked_model: str) -> "Decision":
        """Build from a 200's body; one without an `answers` object is malformed."""
        if not isinstance(payload, dict) or not isinstance(payload.get("answers"), dict):
            return cls.failed("malformed_response", status_code=200)
        usage = payload.get("usage") if isinstance(payload.get("usage"), dict) else {}
        model = payload.get("model")
        tokens = _amount(usage.get("input_tokens"))
        return cls(
            ok=True,
            answers=payload["answers"],
            model=model if isinstance(model, str) and model else asked_model,
            input_tokens=int(tokens) if tokens is not None and tokens <= _MAX_TOKENS else 0,
            cost_usd=_amount(usage.get("cost")),
            status_code=200,
        )


class JevClient:
    """Asks Jev. Disabled when no OpenRouter key is configured."""

    def __init__(self, api_key: Optional[str], model: str, *, url: str = DECISIONS_URL):
        self._api_key = (api_key or "").strip()
        self.model = model
        self._url = url
        self._log = get_logger("jev_client")

    @property
    def enabled(self) -> bool:
        return bool(self._api_key)

    def decide(self, state: Any, questions: Mapping[str, Any]) -> Decision:
        """One request: every question in `questions`, asked about `state`."""
        if not self.enabled:
            return Decision.failed("no_key")
        started = time.monotonic()
        error: Optional[str] = None
        try:
            response = requests.post(
                self._url,
                json={"model": self.model, "state": state, "questions": dict(questions)},
                headers={"Authorization": f"Bearer {self._api_key}", "Accept": "application/json"},
                timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS),
            )
            if response.status_code == 200:
                try:
                    payload = response.json()
                except ValueError:
                    # A 200 whose body is not JSON. requests raises its own JSONDecodeError here,
                    # which is a RequestException too: read it before the handlers below can.
                    payload = None
                result = Decision.from_payload(payload, self.model)
            else:
                error = _excerpt(response.text)
                result = Decision.failed(f"http_{response.status_code}", detail=error,
                                         status_code=response.status_code)
        except requests.Timeout:
            result = Decision.failed("timeout")
        except (requests.RequestException, ValueError) as exc:
            # ValueError: a request that could not be built, such as a key no header can carry
            error = type(exc).__name__
            result = Decision.failed("unreachable", detail=error)
        if not result.ok:
            self._log.warning(
                "jev_call_failed", reason=result.reason, status_code=result.status_code, error=error,
                model=self.model, elapsed_ms=round((time.monotonic() - started) * 1000),
            )
        return result


def jev_client_from_settings(settings=None) -> JevClient:
    settings = settings or default_settings
    key = settings.openrouter_api_key
    return JevClient(key.get_secret_value() if key is not None else None, settings.news_claims_model)
