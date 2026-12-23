"""POST /v1/internal/live-plays: the games asked for are read, kept, and what changed is the answer."""

import os
from datetime import date

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import live_plays
from pipelines.extractors.nba_plays import PlaysFile, PlaysRefused, PlaysUnread
from services import game_plays
from tests.plays_file import DUNK, TIP

pytestmark = pytest.mark.api

PATH = "/v1/internal/live-plays"
TOKEN = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}


@pytest.fixture
def client(monkeypatch):
    async def same_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(live_plays, "run_in_db_thread", same_thread)
    monkeypatch.setattr(game_plays, "stored_copies", lambda games: {"g1": game_plays.Have('"a"', None)})
    app = FastAPI()
    app.include_router(live_plays.router, prefix="/v1/internal")
    return TestClient(app)


@pytest.fixture
def files(monkeypatch):
    """What the NBA has for each game; `files.asked` is the copy each read said it had."""
    class Files(dict):
        asked: dict = {}

    said = Files()
    said.asked = {}

    def read(game_id, etag=None, last_modified=None):
        said.asked[game_id] = etag
        file = said[game_id]
        if isinstance(file, Exception):
            raise file
        return file

    monkeypatch.setattr(game_plays, "read_plays_file", read)
    return said


def kept(monkeypatch, changes):
    calls = []

    def keep(game_id, game_date, file):
        calls.append((game_id, game_date))
        change = changes.get(game_id)
        if isinstance(change, Exception):
            raise change
        return change

    monkeypatch.setattr(game_plays, "keep", keep)
    return calls


def change(game_id, rev=4):
    plays = game_plays.plays_from_actions([DUNK])
    return {"game_id": game_id, "game_date": "2026-12-20", "rev": rev, "final": False, "plays": plays, "gone": [3]}


def ask(client, *games, game_date="2026-12-20"):
    return client.post(PATH, json={"game_date": game_date, "games": list(games)}, headers=TOKEN)


def test_what_changed_is_the_answer(client, files, monkeypatch):
    files.update(g1=None, g2=PlaysFile([TIP, DUNK]), g3=PlaysFile([TIP]), g4=PlaysUnread("HTTP 403"))
    calls = kept(monkeypatch, {"g2": change("g2")})

    body = ask(client, "g3", "g1", "g2", "g4", "g2").json()

    assert body["status"] == "success"
    (only,) = body["data"]["changes"]
    assert (only["game_id"], only["rev"], only["gone"]) == ("g2", 4, [3])
    assert (only["plays"][0]["words"], only["plays"][0]["players"]) == ("makes alley-oop dunk", [1641705, 1642264])
    assert body["data"]["unread"] == ["g4"]
    # An unchanged file is not stored again, and each game is read once, saying which copy is here
    assert calls == [("g2", date(2026, 12, 20)), ("g3", date(2026, 12, 20))]
    assert files.asked == {"g1": '"a"', "g2": None, "g3": None, "g4": None}


def test_a_game_that_cannot_be_kept_costs_the_others_nothing(client, files, monkeypatch):
    files.update(g1=PlaysFile([TIP]), g2=PlaysFile([TIP]))
    kept(monkeypatch, {"g1": RuntimeError("deadlock"), "g2": change("g2")})

    body = ask(client, "g1", "g2").json()

    assert [c["game_id"] for c in body["data"]["changes"]] == ["g2"]
    assert (body["status"], body["data"]["unread"]) == ("success", ["g1"])


def test_storing_nothing_at_all_is_an_error(client, files, monkeypatch):
    """Not the answer of a file that changed nothing."""
    files.update(g1=PlaysFile([TIP]))
    kept(monkeypatch, {"g1": RuntimeError("deadlock")})

    body = ask(client, "g1").json()

    assert (body["status"], body["data"]) == ("error", {"changes": [], "unread": ["g1"]})


def test_reading_nothing_at_all_is_an_error(client, files):
    files.update(g1=PlaysUnread("HTTP 403"), g2=PlaysUnread("HTTP 403"))

    body = ask(client, "g1", "g2").json()

    assert (body["status"], body["data"]) == ("error", {"changes": [], "unread": ["g1", "g2"]})


def test_it_takes_the_pipeline_token_and_a_real_date(client):
    assert client.post(PATH, json={"game_date": "2026-12-20", "games": []}).status_code in (401, 403)
    assert ask(client, "g1", game_date="tonight").status_code == 422


def test_a_refusal_leaves_the_plays_alone_for_a_while(client, files, monkeypatch):
    monkeypatch.setattr(game_plays, "pace", game_plays._Pace())
    files.update(g1=PlaysRefused("refused (HTTP 403)"), g2=PlaysFile([TIP]))
    kept(monkeypatch, {"g2": {"game_id": "g2", "game_date": "2026-12-20", "rev": 1, "final": False, "plays": [], "gone": []}})

    ask(client, "g1", "g2")

    assert game_plays.pace.next(["g1", "g2"]) == []
