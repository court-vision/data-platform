"""
Writing to the trigger runner's bus (ops.events, the backend's migrations 0066 and 0069).

An event says something happened ("slate.final": every game of a night is final and stored); a
due event says when something should next be looked at ("post_game.due": the night's next gate
opens at 2:00 CST). cron-runner is the only reader: it starts the jobs that take a kind, and
holds a due event until its time. ops.emit_due replaces the due event of the same kind and keys
that no job has handled yet, so one night or one day has one due time, its newest; ops.cancel_due
drops it. Keys are arrays, as on every event ({"dates": ["2026-12-12"]}), and a due event is
replaced only by one with exactly the same keys.

Blocking DB: call through `run_in_db_thread` from a route. None of them raises: a bus that cannot
be written to is logged as an error (emit_due also answers False) and the caller's own work stands (an event is how the next
step starts, so a lost one shows as a step that did not happen; the post-game sweep is what says
so for a night).
"""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Iterable

from core.logging import get_logger
from db.base import db

log = get_logger("events")


def date_keys(dates: Iterable[date]) -> dict:
    """{"dates": [...]} in the bus's form (ISO dates, sorted, no repeats)."""
    return {"dates": sorted({d.isoformat() for d in dates})}


def emit(kind: str, keys: dict) -> None:
    """Record that something happened (ops.emit_event)."""
    try:
        db.execute_sql("SELECT ops.emit_event(%s, %s::jsonb)", (kind, json.dumps(keys)))
        log.info("event_emitted", kind=kind, keys=keys)
    except Exception as e:
        log.error("event_emit_failed", kind=kind, keys=keys, error=str(e)[:300])


def emit_once(kind: str, keys: dict) -> bool:
    """Record that something happened, unless an event of `kind` with exactly `keys` is on the bus already.

    For an event that says a thing is done once (a night's game log stored): a
    later look that finds it done records it if the run that did it never got to
    (the process restarted in between), and records nothing if it did. The bus
    keeps events 14 days, which is the memory this has. Two callers at once are
    serialized on a transaction lock for the kind and keys. True when it
    recorded the event. A bus that cannot be read records it anyway: a repeat
    is a rerun of something idempotent, a missing one is a step that never
    happens.
    """
    payload = json.dumps(keys)
    try:
        with db.atomic():
            db.execute_sql(
                "SELECT pg_advisory_xact_lock(hashtext(%s || ' ' || %s::jsonb::text))", (kind, payload)
            )
            recorded = db.execute_sql(
                "SELECT EXISTS (SELECT 1 FROM ops.events WHERE kind = %s AND keys = %s::jsonb)",
                (kind, payload),
            ).fetchone()[0]
            if recorded:
                return False
            db.execute_sql("SELECT ops.emit_event(%s, %s::jsonb)", (kind, payload))
        log.info("event_emitted", kind=kind, keys=keys, once=True)
        return True
    except Exception as e:
        log.error("event_emit_once_check_failed", kind=kind, keys=keys, error=str(e)[:300])
    emit(kind, keys)
    return True


def emit_due(kind: str, keys: dict, due_at: datetime) -> bool:
    """Set (or move) when `kind` for `keys` is next due (ops.emit_due). `due_at` must be aware.

    False when it could not be written: a caller whose next step rests on it
    alone (nothing else will ask again) answers with a failure, so cron-runner
    sends the event again.
    """
    if due_at.tzinfo is None:
        raise ValueError("a due time is aware")
    try:
        db.execute_sql(
            "SELECT ops.emit_due(%s, %s::jsonb, %s)", (kind, json.dumps(keys), due_at.isoformat())
        )
        log.info("due_event_set", kind=kind, keys=keys, due_at=due_at.isoformat())
        return True
    except Exception as e:
        log.error("due_event_failed", kind=kind, keys=keys, due_at=due_at.isoformat(), error=str(e)[:300])
        return False


def cancel_due(kind: str, keys: dict) -> None:
    """Drop `kind`'s unhandled due event for `keys`, if there is one (ops.cancel_due)."""
    try:
        db.execute_sql("SELECT ops.cancel_due(%s, %s::jsonb)", (kind, json.dumps(keys)))
    except Exception as e:
        log.error("due_event_cancel_failed", kind=kind, keys=keys, error=str(e)[:300])
