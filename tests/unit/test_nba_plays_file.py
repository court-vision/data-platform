"""Reading a game's play-by-play file (pipelines/extractors/nba_plays.py)."""

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from core.settings import settings
from pipelines.extractors import nba_plays
from pipelines.extractors.nba_plays import PlaysRefused, PlaysUnread, read_plays_file
from tests.plays_file import DUNK, TIP

pytestmark = pytest.mark.unit

GAME = "0022600400"
WRITTEN = datetime(2026, 12, 20, 20, 11, 35, tzinfo=timezone.utc)
FILE = {"meta": {}, "game": {"gameId": GAME, "actions": [TIP, DUNK]}}


@pytest.fixture
def cdn(monkeypatch):
    """The CDN: `cdn.answer(status, body, **headers)` sets what it says, `cdn.asked` is what it was asked."""
    state = SimpleNamespace(asked=[], says=None)

    def answer(status=200, body=FILE, **headers):
        content = body if isinstance(body, bytes) else json.dumps(body).encode()
        state.says = SimpleNamespace(status_code=status, content=content,
                                     headers={k.replace("_", "-"): v for k, v in headers.items()})

    def get(url, **how):
        state.asked.append((url, how))
        if isinstance(state.says, Exception):
            raise state.says
        return state.says

    state.answer = answer
    monkeypatch.setattr(nba_plays, "get_cdn_file", get)
    answer()
    return state


def test_the_whole_game_comes_back_with_which_copy_it_is(cdn):
    cdn.answer(etag='"abc"', last_modified="Sun, 20 Dec 2026 20:11:35 GMT")

    file = read_plays_file(GAME)

    assert file.actions == [TIP, DUNK]
    assert (file.etag, file.last_modified) == ('"abc"', WRITTEN)
    assert cdn.asked[0][0].endswith("/liveData/playbyplay/playbyplay_0022600400.json")


def test_a_file_without_those_headers_is_still_read(cdn):
    cdn.answer(last_modified="soon")

    assert (read_plays_file(GAME).etag, read_plays_file(GAME).last_modified) == (None, None)


@pytest.mark.parametrize("have,sent", [
    ({}, {}),
    ({"etag": '"abc"', "last_modified": WRITTEN}, {"If-None-Match": '"abc"'}),
    ({"last_modified": WRITTEN}, {"If-Modified-Since": "Sun, 20 Dec 2026 20:11:35 GMT"}),
])
def test_a_read_says_which_copy_it_has(cdn, have, sent):
    read_plays_file(GAME, **have)

    assert cdn.asked[0][1]["headers"] == sent


def test_an_unchanged_file_is_nothing_to_read(cdn):
    cdn.answer(304, b"")

    assert read_plays_file(GAME, etag='"abc"') is None


@pytest.mark.parametrize("status,body", [
    (403, b"<Error><Code>AccessDenied</Code></Error>"), (404, b""), (503, b""),
    (200, b""), (200, b"<html>"), (200, {"game": {}}), (200, {"game": {"actions": None}}), (200, []),
])
def test_anything_else_is_unread(cdn, status, body):
    cdn.answer(status, body)

    with pytest.raises(PlaysUnread):
        read_plays_file(GAME)


@pytest.mark.parametrize("status,body,refused", [
    (403, b"<HTML><HEAD>\n<TITLE>Access Denied</TITLE>", True), (403, b"", True), (429, b"", True),
    (403, b'<?xml version="1.0"?>\n<Error><Code>AccessDenied</Code></Error>', False),
    (403, b"<Error><Code>AccessDenied</Code></Error>", False), (404, b"", False), (503, b"<HTML>", False),
])
def test_being_turned_away_is_told_from_a_file_that_is_not_there(cdn, status, body, refused):
    cdn.answer(status, body)

    with pytest.raises(PlaysUnread) as unread:
        read_plays_file(GAME)

    assert isinstance(unread.value, PlaysRefused) is refused


def test_no_answer_is_unread(cdn):
    cdn.says = TimeoutError("timed out")

    with pytest.raises(PlaysUnread, match="TimeoutError"):
        read_plays_file(GAME)


def test_it_does_not_go_through_the_paid_proxy_unless_told_to(cdn, monkeypatch):
    monkeypatch.setattr(settings, "nba_api_proxy_url", "http://proxy.invalid:1")
    read_plays_file(GAME)
    monkeypatch.setattr(settings, "live_plays_via_proxy", True)
    read_plays_file(GAME)

    assert [how["proxy_url"] for _, how in cdn.asked] == [None, "http://proxy.invalid:1"]
