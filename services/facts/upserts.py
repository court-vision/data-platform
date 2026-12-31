"""
A source's rows into a table of facts, where most of them say what is there already.

A row that would say nothing new is left alone, so `updated_at` is when a row last changed, and a source can be read every hour.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, Type

from peewee import EXCLUDED, Expression, Model, Tuple, fn

from db.base import db

BATCH = 1000


def upsert(table: Type[Model], rows: Sequence[Mapping[str, Any]], on_conflict: Mapping[str, Any]) -> int:
    """Insert the rows, and where one is there, set these columns of it if any of them changes: with none named, it stays as
    it is. How many were written.

    In the order of their key: a row that is left alone is locked all the same, so two runs that came to the same rows in
    two orders would wait for each other for ever."""
    if not rows:
        return 0
    field, keys = table._meta.fields, list(table._meta.get_primary_keys())
    rows = sorted(rows, key=lambda row: [row[key.name] for key in keys])
    now, written = datetime.now(timezone.utc), 0
    with db.atomic():
        for start in range(0, len(rows), BATCH):
            query = table.insert_many([{**row, "updated_at": now} for row in rows[start:start + BATCH]])
            if on_conflict:
                changed = Expression(
                    Tuple(*(field[name] for name in on_conflict)), "IS DISTINCT FROM", Tuple(*on_conflict.values()), flat=True)
                update = {field[name]: value for name, value in on_conflict.items()} | {field["updated_at"]: EXCLUDED.updated_at}
                query = query.on_conflict(conflict_target=keys, update=update, where=changed)
            else:
                query = query.on_conflict_ignore()
            written += db.execute(query).rowcount
    return written


def take(*columns: str) -> dict[str, Any]:
    """The new row's word."""
    return {name: getattr(EXCLUDED, name) for name in columns}


def fill(table: Type[Model], *columns: str) -> dict[str, Any]:
    """The new row's word where it has one, else what stands."""
    return {name: fn.COALESCE(getattr(EXCLUDED, name), table._meta.fields[name]) for name in columns}


def upsert_listed(table: Type[Model], players: Sequence[Mapping[str, Any]], *columns: str) -> int:
    """Everybody a source lists today, into a sport's table of players. One it has let go of is on no team any more."""
    field, now = table._meta.fields, datetime.now(timezone.utc)
    written = upsert(table, players, take(*columns))
    gone = (table.update({field["team"]: None, field["injury_status"]: None, field["updated_at"]: now})
            .where(field["id"].not_in([p["id"] for p in players]), field["team"].is_null(False) | field["injury_status"].is_null(False)))
    return written + gone.execute()
