"""
What cron-runner posts to a job it starts on events (the trigger runner's bus, ops.events): the
events that started the run, oldest first. A clock run posts no body. `keys` is what the event
touched, by kind; a route reads the kinds it takes and leaves the rest. A due event carries the
time it was due (`due_at`).
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Iterable, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class JobEvent(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: int = Field(gt=0)
    kind: str = Field(max_length=64)
    keys: dict[str, Any] = Field(default_factory=dict)
    at: Optional[datetime] = None
    due_at: Optional[datetime] = None


class JobEvents(BaseModel):
    """POST body of a cron-runner event run."""

    model_config = ConfigDict(extra="ignore")

    trigger: Literal["event", "clock"] = "event"
    events: list[JobEvent] = Field(default_factory=list, max_length=1000)

    def dates(self, kinds: Iterable[str]) -> list[date]:
        """The dates the events of `kinds` name (keys.dates), oldest first. Unreadable ones are left out."""
        wanted = set(kinds)
        out: set[date] = set()
        for event in self.events:
            if event.kind not in wanted:
                continue
            values = event.keys.get("dates")
            if not isinstance(values, list):
                continue
            for value in values:
                try:
                    out.add(date.fromisoformat(str(value)))
                except ValueError:
                    continue
        return sorted(out)
