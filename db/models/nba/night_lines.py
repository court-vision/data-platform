"""
nba.night_lines (migration 0088): every player's projected and actual line for
a night, whole, and the steps the projection was built in.

A line is a list of figures in one fixed order, `FIGURES` in
services/pages/model_lines.py: fantasy points, minutes, then the twelve stats. It is
what he does if he plays; `chance` is that he does. `steps` holds one such list
after each step of the model, in the order of the night's `ModelScore.steps`.

data-platform's model_score pipeline writes a night's rows with its score
(`replace_night`) and its dashboard's Model page reads them. Every row can be
made again from the stored projections and the box scores.
"""

from datetime import date, datetime, timezone
from typing import Iterable, Mapping

from peewee import CharField, CompositeKey, DateField, FloatField, IntegerField
from playhouse.postgres_ext import ArrayField, DateTimeTZField

from db.base import BaseModel

# Rows a statement writes: two of them hold a full night
_CHUNK = 200


def _now() -> datetime:
    return datetime.now(timezone.utc)


class NightLine(BaseModel):
    game_date = DateField()
    player_id = IntegerField()
    season = CharField(max_length=7)
    team = CharField(max_length=8)                          # as he was projected that morning
    chance = FloatField()                                   # that he plays
    projected = ArrayField(FloatField, index=False)
    actual = ArrayField(FloatField, null=True, index=False)     # None: he did not play
    steps = ArrayField(FloatField, dimensions=2, null=True, index=False)
    updated_at = DateTimeTZField(default=_now)

    class Meta:
        table_name = "night_lines"
        schema = "nba"
        primary_key = CompositeKey("game_date", "player_id")
        indexes = ((("player_id", "game_date"), False),)

    @classmethod
    def replace_night(cls, game_date: date, season: str, rows: Iterable[Mapping]) -> None:
        """Store a night's rows in place of the ones it had. Call it in a transaction."""
        cls.delete().where(cls.game_date == game_date).execute()
        now = _now()
        stored = [{**row, "game_date": game_date, "season": season, "updated_at": now} for row in rows]
        for at in range(0, len(stored), _CHUNK):
            cls.insert_many(stored[at:at + _CHUNK]).execute()
