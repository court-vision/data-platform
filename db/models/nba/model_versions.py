"""
nba.model_versions (migrations 0086, 0090): the pricing model's numbers fitted again,
and which of them the engine prices from.

A row is what the engine answered to a refit (features, `engine/src/fit/`):
its coefficients whole, what moved, and how it did on past seasons against the
version that was in force. The engine prices from the row adopted last, of
those not dropped and fitted from the file its build carries (`base`); with
none, from that file.

data-platform's model_refit pipeline writes a row, never adopted. One that
passes is tried on the nights since (`trial`, the model_trial pipeline) and
adopted when it held; the dashboard's Refits page adopts and drops them too
(services/facts/model_versions.py). Nothing else in a row ever changes.
"""

from datetime import datetime, timezone
from typing import Iterable

from peewee import BigAutoField, BooleanField, CharField, DateTimeField, IntegerField, TextField, UUIDField
from playhouse.postgres_ext import BinaryJSONField

from db.base import BaseModel


def _now() -> datetime:
    return datetime.now(timezone.utc)


class ModelVersion(BaseModel):
    id = BigAutoField()
    created_at = DateTimeField(default=_now)
    base = TextField()                          # the version of the engine's file it is a refit of
    held_to = TextField()                       # the version it was fitted from and scored against
    weights = BinaryJSONField(index=False)      # the engine's own document: only the engine reads into it
    moved = BinaryJSONField(index=False)
    seasons = BinaryJSONField(index=False)
    nights = IntegerField()
    lines = IntegerField()
    board = BinaryJSONField(index=False)
    groups = BinaryJSONField(index=False)
    verdict = CharField(max_length=12)
    passes = BooleanField()                     # whether it may be adopted
    adopted_at = DateTimeField(null=True)
    adopted_by = TextField(null=True)
    dropped_at = DateTimeField(null=True)
    trial = BinaryJSONField(index=False, null=True)     # the engine's newest answer on the nights since
    trial_ended_at = DateTimeField(null=True)           # when it held or did harm
    pipeline_run_id = UUIDField(null=True)

    class Meta:
        table_name = "model_versions"
        schema = "nba"

    @classmethod
    def standing(cls, base: str) -> Iterable["ModelVersion"]:
        """The versions of the file `base` that are adopted and not dropped, by number alone. An
        engine that carries that file prices from the first, or from the file when there is none: it
        asks the table the same (features, `engine/src/load.rs`, `Weights::in_force`)."""
        return (
            cls.select(cls.id)
            .where((cls.base == base) & cls.adopted_at.is_null(False) & cls.dropped_at.is_null())
            .order_by(cls.adopted_at.desc(), cls.id.desc())
        )
