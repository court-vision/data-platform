"""
A game's plays, kept as the NBA's file has them (nba.game_plays, nba.game_play_feeds).

The file is always the whole game, and the NBA changes what it already said: it
edits a play, or takes one back and enters it again under another number, minutes
later. So a read is compared whole with what is stored. What is new or different is
written, what the file no longer has is deleted, and any of that moves the game's
`rev` by one, in one transaction. The difference is also the push: it is what the
live-plays route answers with, and what a subscriber lays over the plays it has.

Two things a read is not trusted on. A copy older than the one stored (`last_modified`:
the CDN's machines are not all as fresh) is left alone, or it would take back plays
that stand. And a file with no plays in it never empties a game that has some.

Reading the files is kept away from the database (`start_reads`), and from the thread
pool the rest of the service runs on: ten slow reads would otherwise hold the threads
the live stat lines need.

The live box scores come from the same server, and they matter more. It seems to
turn a caller away for a while when it is asked too much (2026-12-23, reading a season's
files at eight a second), so plays are asked for sparingly: a few games a look, and none
for a while after a refusal (`plays_due`).
"""

from __future__ import annotations

import contextvars
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timezone
from functools import lru_cache
from typing import Any, Iterable, Mapping, Optional, Union

from cv_core.logging import get_logger
from core.settings import settings
from db.base import db
from cv_core.db.models.nba.game_plays import GamePlay, GamePlayFeed
from cv_core.db.models.nba.games import Game, season_type_for
from pipelines.extractors.nba_plays import PlaysFile, PlaysRefused, PlaysUnread, read_plays_file
from pipelines.game_logs import LOADED_SEASON_TYPES
from pipelines.transformers.plays import PLAY_FIELDS, game_over, plays_from_actions
from schemas.live_stats import LiveSheetGame

log = get_logger("game_plays")

_IN_PLAY, _FINAL = 2, 3


@dataclass(frozen=True)
class Have:
    """The copy of a game's file that is stored."""

    etag: Optional[str] = None
    last_modified: Optional[datetime] = None


@dataclass(frozen=True)
class Read:
    """One game's file: what it says, or `file` None when it is still the stored copy."""

    game_id: str
    file: Optional[PlaysFile]


@dataclass(frozen=True)
class Unread:
    game_id: str
    why: str
    refused: bool = False


# ---- which games ---------------------------------------------------------------------------


# A final is read again after its own night and the next ones, this many nights with games in all (a day without
# games has no run): a correction can come a day late, and a read that failed gets another. An unchanged file
# costs a "not modified".
_CORRECTED_FOR = 3


# At most this many games' plays a look (a look is gofer's 5 s beat), the longest unasked first: with twelve games
# on, each is read every other look, and the box scores keep most of what the server allows.
_GAMES_A_LOOK = 6

# How long to leave the plays alone after a look with a refusal in it, twice as long after each one more in a row.
_REST_SECONDS, _LONGEST_REST = 15.0, 600.0


class _Pace:
    """When each game was last asked for, and until when none is. In memory: gofer's calls all reach one process,
    and a new one starting afresh costs a look."""

    def __init__(self) -> None:
        self.asked: dict[str, float] = {}
        self.refusals = 0
        self.rest_until = 0.0

    def next(self, due: Iterable[str]) -> list[str]:
        if time.monotonic() < self.rest_until:
            return []
        return sorted(sorted(due, key=lambda game_id: (self.asked.get(game_id, 0.0), game_id))[:_GAMES_A_LOOK])

    def looked(self, reads: Iterable[Union[Read, Unread]]) -> None:
        """What a live look came back with."""
        now, refused = time.monotonic(), 0
        self.asked = {game_id: at for game_id, at in self.asked.items() if now - at < 3600}
        for read in reads:
            self.asked[read.game_id] = now
            refused += isinstance(read, Unread) and read.refused
        if not refused:
            self.refusals = 0
            return
        rest = min(_REST_SECONDS * 2 ** self.refusals, _LONGEST_REST)
        self.refusals = min(self.refusals + 1, 10)
        self.rest_until = now + rest
        log.warning("plays_refused", games=refused, rest_seconds=rest)


pace = _Pace()


def plays_due(games: Iterable[LiveSheetGame]) -> list[str]:
    """The night's games whose plays are to be read now: in play, or over and not yet read to the end. Not all at
    once on a full night, and none while the NBA is left alone after a refusal."""
    status = {game.game_id: game.game_status for game in games}
    over = [game_id for game_id, state in status.items() if state == _FINAL]
    done = set()
    if over:
        done = {game_id for (game_id,) in GamePlayFeed.select(GamePlayFeed.game_id).where(
            GamePlayFeed.game_id.in_(over) & GamePlayFeed.final).tuples()}
    return pace.next(game_id for game_id, state in status.items()
                     if state == _IN_PLAY or (state == _FINAL and game_id not in done))


def games_to_settle(night: date, season: str) -> list[tuple[str, date]]:
    """After a night: its finals and those of the nights just before, for what the NBA has corrected since, and
    any earlier game of the season whose plays are missing or stop short. Newest first. Only games whose box
    scores are kept too: what a preseason game had while it was on is all it gets."""
    over = (Game.season == season) & (Game.status == "final") & (Game.game_date <= night)
    nights = [day for (day,) in Game.select(Game.game_date).where(over).distinct()
              .order_by(Game.game_date.desc()).limit(_CORRECTED_FOR).tuples()]
    rows = (
        Game.select(Game.game_id, Game.game_date)
        .left_outer_join(GamePlayFeed, on=(GamePlayFeed.game_id == Game.game_id))
        .where(over & (Game.game_date.in_(nights) | GamePlayFeed.final.is_null() | ~GamePlayFeed.final))
        .order_by(Game.game_date.desc(), Game.game_id)
    )
    return [(game_id, day) for game_id, day in rows.tuples() if season_type_for(game_id) in LOADED_SEASON_TYPES]


# ---- reading the files ---------------------------------------------------------------------


def stored_copies(game_ids: Iterable[str]) -> dict[str, Have]:
    """The copy each game was last read from. Blocking DB."""
    rows = GamePlayFeed.select(GamePlayFeed.game_id, GamePlayFeed.etag, GamePlayFeed.last_modified).where(
        GamePlayFeed.game_id.in_(list(game_ids)))
    return {game_id: Have(etag, last_modified) for game_id, etag, last_modified in rows.tuples()}


@lru_cache(maxsize=1)
def _readers() -> ThreadPoolExecutor:
    return ThreadPoolExecutor(max_workers=max(1, settings.live_plays_workers), thread_name_prefix="plays")


def start_reads(game_ids: Iterable[str], have: Mapping[str, Have]) -> list[Future[Union[Read, Unread]]]:
    """Start reading each game's file, on this module's own threads. A read never raises: see `Unread`."""
    return [
        _readers().submit(contextvars.copy_context().run, _read, game_id, have.get(game_id, Have()))
        for game_id in game_ids
    ]


def _read(game_id: str, have: Have) -> Union[Read, Unread]:
    try:
        return Read(game_id, read_plays_file(game_id, have.etag, have.last_modified))
    except PlaysUnread as exc:
        log.warning("plays_unread", game_id=game_id, why=str(exc))
        return Unread(game_id, str(exc), refused=isinstance(exc, PlaysRefused))


# ---- keeping them --------------------------------------------------------------------------

_COLUMNS = [getattr(GamePlay, name) for name in PLAY_FIELDS]
_REPLACED = [getattr(GamePlay, name) for name in PLAY_FIELDS if name != "play_id"]


def keep(game_id: str, game_date: date, file: PlaysFile) -> Optional[dict[str, Any]]:
    """Store what the file changes and return it, in the shape of a PlaysChange; None when nothing did. Blocking DB."""
    plays = {play["play_id"]: play for play in plays_from_actions(file.actions)}
    with db.atomic():
        # Two reads of a game can overlap (gofer's and the night's settling), so one waits for the other's rows.
        GamePlayFeed.insert(game_id=game_id, game_date=game_date, rev=0, final=False).on_conflict_ignore().execute()
        feed = GamePlayFeed.select().where(GamePlayFeed.game_id == game_id).for_update().get()
        if file.last_modified and feed.last_modified and file.last_modified < feed.last_modified:
            return None
        stored = {play["play_id"]: play
                  for play in GamePlay.select(*_COLUMNS).where(GamePlay.game_id == game_id).dicts()}
        if stored and not plays:
            return None
        changed = [play for play_id, play in plays.items() if stored.get(play_id) != play]
        gone = sorted(stored.keys() - plays.keys())
        final = game_over(plays.values())

        if changed:
            GamePlay.insert_many([{"game_id": game_id, **play} for play in changed]).on_conflict(
                conflict_target=[GamePlay.game_id, GamePlay.play_id], preserve=_REPLACED).execute()
        if gone:
            GamePlay.delete().where((GamePlay.game_id == game_id) & GamePlay.play_id.in_(gone)).execute()
        moved = bool(changed or gone or final != feed.final)
        feed.rev += moved
        # An answer without a date leaves the newest one known, or an older copy could follow it in.
        feed.final, feed.etag, feed.last_modified = final, file.etag, file.last_modified or feed.last_modified
        feed.updated_at = datetime.now(timezone.utc)
        feed.save()
    if not moved:
        return None
    return {"game_id": game_id, "game_date": game_date.isoformat(), "rev": feed.rev, "final": final,
            "plays": changed, "gone": gone}


def keep_all(game_date: date, reads: Iterable[Union[Read, Unread]]) -> tuple[list[dict[str, Any]], list[str]]:
    """What the files changed, game by game, and the games whose plays could not be read or stored: one of those
    does not cost the others theirs."""
    changes, failed = [], []
    for read in reads:
        if isinstance(read, Unread):
            failed.append(read.game_id)
            continue
        if read.file is None:
            continue
        try:
            change = keep(read.game_id, game_date, read.file)
        except Exception as exc:
            log.error("plays_not_kept", game_id=read.game_id, error=f"{type(exc).__name__}: {str(exc)[:300]}")
            failed.append(read.game_id)
            continue
        if change:
            changes.append(change)
    return changes, failed
