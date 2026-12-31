"""
The backend in this repository's tests, as `tests.features_fakes` is for the features service: every
fake of it answers through here, held to its contract (`typestry.backend_jobs`). `envelope` is an answer
as it goes over the wire, `answered` one as this platform reads it off it, and `StandIn` turns a real
client into one whose backend a test writes. One the backend could not send raises.
"""

from __future__ import annotations

import json
from typing import Any, Optional

from pydantic import TypeAdapter
from typestry import Route

from services.clients.backend_door import data_of
from services.clients.service_client import NoAnswer

USAGE = {"model": "claude-opus-5-5", "input_tokens": 2000, "output_tokens": 500, "cache_read_input_tokens": 1000,
         "cache_creation_input_tokens": 0, "cost_micros": 18200, "fallback": False}


def envelope(data: Any) -> dict:
    return {"status": "success", "message": "ok", "data": data, "error_code": None, "timestamp": None}


def answered(route: Route[Any, Any, Any], data: Any) -> Any:
    """`data` as this platform would read it off the wire."""
    return data_of(route.read(json.dumps(envelope(data))))


def proposal(**over: Any) -> dict:
    """What the analyst answered, whole: nothing to write unless a test says otherwise."""
    return {"decision": "none", "reason": "", "kind": "other", "return_date": None, "return_earliest": None,
            "return_latest": None, "out_for_season": False, "minutes": None, "usage": None, "until_date": None,
            "until_player_id": None, "confidence": "possible", "review_date": None, "cites": [],
            "against_owner_note": None, **over}


def read(outcome: str = "read", **over: Any) -> dict:
    """How one analyst read went."""
    return {"outcome": outcome, "proposal": proposal() if outcome == "read" else None, "detail": None,
            "usage": None if outcome in ("budget", "off") else USAGE, "prompt_version": "analyst-1",
            "month_spent_micros": 18200, "month_cap_micros": 40_000_000, **over}


class StandIn:
    """Mixed into a client: its backend is `answer`, or away for the reason in `fail`."""

    def __init__(self) -> None:
        super().__init__("http://backend.test", "standin-token")
        # every question asked, as (route, body, query)
        self.asked: list[tuple[str, Any, Any]] = []
        self.fail: Optional[NoAnswer] = None

    def answer(self, route: Route[Any, Any, Any], body: Any) -> Any:
        """The answer's `data`."""
        raise NotImplementedError

    def _send(self, route: Route[Any, Any, Any], body: Any, timeout: float, correlation_id: Optional[str],
              query: Any = None) -> bytes:
        # as the wire carries it: a body JSON can't hold fails here, as it would on the way out
        for kind, sent in ((route.takes, body), (route.query, query)):
            TypeAdapter(kind).validate_json(json.dumps(sent), strict=True)
        self.asked.append((route.name, body, query))
        if self.fail:
            raise self.fail
        return json.dumps(envelope(self.answer(route, body))).encode()
