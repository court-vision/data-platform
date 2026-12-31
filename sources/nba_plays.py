"""
The NBA's play-by-play file for one game, on cdn.nba.com beside its live box score.

The file is there from about the tip on, is written again within seconds of a play,
and stays up after the game. It is always the whole game: 430 KB at the end of one,
34 KB as sent. A play is edited, or taken back and entered again under another
number, minutes after it happened.

It is read directly, not through the paid proxy the rest of the NBA calls can take
(`LIVE_PLAYS_VIA_PROXY`): the backend reads the box scores beside it the same way.

A read says which copy it already has, so a file that has not changed costs no
download. The CDN answers from many machines and one can be a few seconds behind
another, so whether a copy is newer is the store's to judge (services/facts/game_plays.py),
by `last_modified`.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from email.utils import format_datetime, parsedate_to_datetime
from typing import Any, Optional

from core.settings import settings
from sources.patches import get_cdn_file

PLAYS_URL = "https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{game_id}.json"


class PlaysUnread(RuntimeError):
    """The file could not be read: not there yet, refused, or not what it should be."""


class PlaysRefused(PlaysUnread):
    """The NBA turned the ask away, whatever the file: it was asked too much. Ask it less, not again."""


@dataclass(frozen=True)
class PlaysFile:
    actions: list[dict[str, Any]]
    etag: Optional[str] = None
    last_modified: Optional[datetime] = None


def read_plays_file(
    game_id: str, etag: Optional[str] = None, last_modified: Optional[datetime] = None
) -> Optional[PlaysFile]:
    """The game's file, or None when it is still the copy with this `etag` (or, without one, this `last_modified`).

    One ask, and one more on a new connection when nothing answers. Nothing is retried past that:
    while a game is on, the next look is seconds away.
    """
    have = {}
    if etag:
        have["If-None-Match"] = etag
    elif last_modified:
        have["If-Modified-Since"] = format_datetime(last_modified, usegmt=True)
    try:
        response = get_cdn_file(
            PLAYS_URL.format(game_id=game_id),
            proxy_url=settings.nba_api_proxy_url if settings.live_plays_via_proxy else None,
            headers=have,
            timeout=settings.live_plays_timeout_seconds,
        )
    except Exception as exc:
        raise PlaysUnread(f"{type(exc).__name__}: {str(exc)[:200]}") from exc
    if response.status_code == 304:
        return None
    if _refused(response):
        raise PlaysRefused(f"refused (HTTP {response.status_code})")
    if response.status_code != 200:
        raise PlaysUnread(f"HTTP {response.status_code}")
    try:
        actions = json.loads(response.content)["game"]["actions"]
    except (ValueError, KeyError, TypeError) as exc:
        raise PlaysUnread(f"not a play-by-play file: {type(exc).__name__}") from exc
    if not isinstance(actions, list):
        raise PlaysUnread("not a play-by-play file: no list of actions")
    return PlaysFile(actions, response.headers.get("etag"), _http_time(response.headers.get("last-modified")))


def _refused(response) -> bool:
    """A 403 is two things on this server. For a file that isn't there it is the file store's own short XML; from
    the front door, which turns away whoever asks too much, it is a page of HTML."""
    return response.status_code == 429 or (
        response.status_code == 403 and not response.content.lstrip().startswith((b"<?xml", b"<Error")))


def _http_time(value: Optional[str]) -> Optional[datetime]:
    try:
        return parsedate_to_datetime(value) if value else None
    except ValueError:
        return None
