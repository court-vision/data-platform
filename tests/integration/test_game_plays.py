"""A game's plays kept as the NBA's file has them (services/game_plays.py), and the night's settling of them
(pipelines/game_plays.py), against Postgres."""

import asyncio
from datetime import date, datetime, timedelta, timezone

import pytest

from cv_core.db.models.nba.game_plays import GamePlay, GamePlayFeed
from cv_core.db.models.nba.games import Game
from pipelines import game_plays as pipeline
from pipelines.extractors.nba_plays import PlaysFile, PlaysRefused, PlaysUnread
from pipelines.game_plays import GamePlaysPipeline
from schemas.common import ApiStatus
from schemas.live_plays import PlaysChange
from schemas.live_stats import LiveSheetGame
from services import game_plays
from tests.plays_file import BOARD, CASTLE, DUNK, END, MISS, TIP, WEMBY, action

pytestmark = pytest.mark.integration

NIGHT = date(2026, 12, 20)
GAME = "0022600400"
AT = datetime(2026, 12, 20, 20, 11, 35, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def quickly(monkeypatch):
    monkeypatch.setattr(pipeline, "PAUSE_SECONDS", 0.0)
    monkeypatch.setattr(game_plays, "pace", game_plays._Pace())


def keep(*actions, at=AT, game_id=GAME, etag=None):
    return game_plays.keep(game_id, NIGHT, PlaysFile(list(actions), etag, at))


def stored(game_id=GAME):
    return [p.play_id for p in GamePlay.select().where(GamePlay.game_id == game_id).order_by(GamePlay.position)]


def feed(game_id=GAME):
    return GamePlayFeed.get_by_id(game_id)


def test_the_first_read_is_the_whole_game_so_far(integration_db):
    change = keep(TIP, DUNK, etag='"a"')

    assert (change["game_id"], change["game_date"], change["rev"], change["final"]) == (GAME, "2026-12-20", 1, False)
    assert ([p["play_id"] for p in change["plays"]], change["gone"]) == ([2, 7], [])
    assert stored() == [2, 7]
    dunk = GamePlay.get((GamePlay.game_id == GAME) & (GamePlay.play_id == 7))
    assert (dunk.player_id, dunk.words, dunk.players, dunk.made) == (WEMBY, "makes alley-oop dunk", [WEMBY, CASTLE], True)
    assert (feed().etag, feed().last_modified) == ('"a"', AT)


def test_a_change_is_only_what_is_new_or_different_and_what_was_taken_back(integration_db):
    keep(TIP, DUNK, MISS, BOARD)
    dunk_edited = {**DUNK, "descriptor": "putback", "assistPlayerNameInitial": None, "personIdsFilter": [WEMBY]}
    board_again = {**BOARD, "actionNumber": 14}

    change = keep(TIP, dunk_edited, MISS, board_again, at=AT + timedelta(seconds=9))

    assert change["rev"] == 2
    assert {p["play_id"]: p["words"] for p in change["plays"]} == {7: "makes putback dunk", 14: "defensive rebound"}
    assert change["gone"] == [10]
    assert stored() == [2, 7, 9, 14]


def test_a_change_laid_over_the_plays_before_it_is_the_plays_after_it(integration_db):
    """What a subscriber does with a change."""
    held = {}
    for at, actions in enumerate([(TIP, DUNK), (TIP, DUNK, MISS, BOARD), (TIP, MISS, {**BOARD, "actionNumber": 14}, END)]):
        change = PlaysChange.model_validate(keep(*actions, at=AT + timedelta(seconds=at)))
        assert change.rev == at + 1
        held = {i: p for i, p in held.items() if i not in change.gone} | {p.play_id: p for p in change.plays}

        assert [p.play_id for p in sorted(held.values(), key=lambda p: p.position)] == stored()


def test_the_same_plays_change_nothing(integration_db):
    keep(TIP, DUNK, etag='"a"')

    assert keep(TIP, DUNK, at=AT + timedelta(seconds=5), etag='"b"') is None
    assert (feed().rev, feed().etag, feed().last_modified) == (1, '"b"', AT + timedelta(seconds=5))


def test_an_older_copy_takes_nothing_back(integration_db):
    keep(TIP, DUNK, MISS)

    assert keep(TIP, DUNK, at=AT - timedelta(seconds=5)) is None
    assert stored() == [2, 7, 9]
    assert (feed().rev, feed().last_modified) == (1, AT)


def test_nor_after_an_answer_that_had_no_date(integration_db):
    keep(TIP, DUNK, MISS)

    assert keep(TIP, DUNK, MISS, at=None) is None
    assert keep(TIP, DUNK, at=AT - timedelta(seconds=5)) is None
    assert (stored(), feed().last_modified) == ([2, 7, 9], AT)


def test_a_file_with_no_plays_never_empties_a_game(integration_db):
    assert keep(at=None) is None
    keep(TIP, DUNK)

    assert keep(at=AT + timedelta(minutes=1)) is None
    assert stored() == [2, 7]


def test_the_end_of_the_game_and_a_final_taken_back(integration_db):
    keep(TIP, DUNK)

    assert keep(TIP, DUNK, END, at=None)["final"] is True
    assert feed().final
    back = keep(TIP, DUNK, at=None)
    assert (back["final"], back["gone"], back["rev"]) == (False, [747], 3)


def test_one_games_plays_are_not_anothers(integration_db):
    keep(TIP, DUNK), keep(TIP, MISS, game_id="0022600401")

    assert (stored(), stored("0022600401")) == ([2, 7], [2, 9])


def listed(game_id, status):
    return LiveSheetGame(game_id=game_id, home_team="SAS", away_team="DAL", home_score=0, away_score=0, period=1,
                         game_clock=None, game_status=status, captured_at=None)


def test_due_are_the_games_in_play_and_those_over_until_read_to_the_end(integration_db):
    keep(TIP, END, game_id="0022600401"), keep(TIP, DUNK, game_id="0022600402")
    # In play on the sheet though its plays once said it ended: a final under review
    keep(TIP, END, game_id="0022600404")

    due = game_plays.plays_due([listed("0022600400", 1), listed("0022600401", 3), listed("0022600402", 3),
                                listed("0022600403", 2), listed("0022600404", 2)])

    assert due == ["0022600402", "0022600403", "0022600404"]


def looked(*reads, at, monkeypatch):
    monkeypatch.setattr(game_plays.time, "monotonic", lambda: at)
    game_plays.pace.looked(reads)


def test_a_full_night_is_read_a_few_games_a_look_in_turn(integration_db, monkeypatch):
    night = [listed(f"00226004{n:02}", 2) for n in range(10)]

    first = game_plays.plays_due(night)
    looked(*(game_plays.Read(game_id, None) for game_id in first), at=1000.0, monkeypatch=monkeypatch)
    second = game_plays.plays_due(night)

    assert (len(first), len(second)) == (6, 6)
    assert set(first) | set(second) == {game.game_id for game in night}


def test_after_a_refusal_the_plays_rest_longer_each_time(integration_db, monkeypatch):
    night, refused = [listed(GAME, 2)], game_plays.Unread(GAME, "refused (HTTP 403)", refused=True)
    now = 1000.0

    for rest in (15, 30, 60, 120, 240, 480, 600, 600):
        looked(refused, at=now, monkeypatch=monkeypatch)
        monkeypatch.setattr(game_plays.time, "monotonic", lambda: now + rest - 1)
        assert game_plays.plays_due(night) == []
        now += rest
        monkeypatch.setattr(game_plays.time, "monotonic", lambda: now)
        assert game_plays.plays_due(night) == [GAME]

    looked(game_plays.Read(GAME, None), at=now, monkeypatch=monkeypatch)
    looked(refused, at=now, monkeypatch=monkeypatch)
    assert game_plays.pace.rest_until == now + 15


def test_a_file_that_is_not_there_is_no_reason_to_rest(integration_db, monkeypatch):
    looked(game_plays.Unread(GAME, "HTTP 403"), at=1000.0, monkeypatch=monkeypatch)

    assert game_plays.plays_due([listed(GAME, 2)]) == [GAME]


# ---- the night's settling ------------------------------------------------------------------


@pytest.fixture
def season(integration_db):
    """Two finals tonight, one of them read to its end; an earlier final never read, one read in full and one cut
    short. The nights with games just before, and those after the break, were read in full."""
    for game_id, day, status in [
        ("0022600400", NIGHT, "final"), ("0022600401", NIGHT, "final"), ("0022600402", NIGHT, "scheduled"),
        ("0022600100", date(2026, 11, 1), "final"), ("0022600101", date(2026, 11, 1), "final"),
        ("0022600102", date(2026, 11, 2), "final"), ("0012600009", date(2026, 10, 5), "final"),
        ("0022500900", date(2026, 3, 4), "final"),
        ("0022600390", BEFORE[0], "final"), ("0022600391", BEFORE[1], "final"),
        ("0022600410", AFTER[0], "scheduled"), ("0022600411", AFTER[1], "scheduled"), ("0022600412", AFTER[2], "scheduled"),
    ]:
        Game.create(game_id=game_id, game_date=day, season="2025-26" if game_id.startswith("00225") else "2026-27",
                    home_team="SAS", away_team="DAL", status=status)
    keep(TIP, DUNK, END), keep(TIP, END, game_id="0022600101"), keep(TIP, DUNK, game_id="0022600102")
    keep(TIP, END, game_id="0022600390"), keep(TIP, END, game_id="0022600391")


BEFORE = [date(2026, 12, 16), date(2026, 12, 15)]
AFTER = [date(2026, 12, 27), date(2026, 12, 28), date(2026, 12, 30)]
TO_SETTLE = ["0022600400", "0022600401", "0022600390", "0022600391", "0022600102", "0022600100"]


def test_settled_are_the_nights_finals_and_the_seasons_gaps(season):
    assert [game_id for game_id, _ in game_plays.games_to_settle(NIGHT, "2026-27")] == TO_SETTLE


def test_a_final_is_read_again_after_three_nights_with_games(season):
    """So one correction read that fails is not the last, also when days without games follow."""
    for night, again in [(AFTER[0], True), (AFTER[1], True), (AFTER[2], False)]:
        Game.update(status="final").where(Game.game_date == night).execute()
        games = [game_id for game_id, _ in game_plays.games_to_settle(night, "2026-27")]
        assert ("0022600400" in games) is again


def run(monkeypatch, read):
    asked = []

    def reads(game_id, etag=None, last_modified=None):
        asked.append((game_id, last_modified))
        return read(game_id)

    monkeypatch.setattr(game_plays, "read_plays_file", reads)
    return asyncio.run(GamePlaysPipeline().run(date_override=NIGHT)), asked


def test_a_run_corrects_the_night_and_fills_the_gaps(season, monkeypatch):
    after = AT + timedelta(hours=5)
    files = {"0022600400": None, "0022600401": PlaysFile([TIP, DUNK, END], None, after),
             "0022600102": PlaysFile([TIP, DUNK, MISS, END], None, after), "0022600100": PlaysFile([TIP, END], None, after)}

    result, asked = run(monkeypatch, files.get)

    assert (result.status, result.records_processed) == (ApiStatus.SUCCESS, len(TO_SETTLE))
    assert sorted(asked)[-2:] == [("0022600400", AT), ("0022600401", None)]
    assert stored("0022600102") == [2, 7, 9, 747]
    assert (feed("0022600100").final, feed("0022600100").game_date) == (True, date(2026, 11, 1))
    assert [game_id for game_id, _ in game_plays.games_to_settle(NIGHT, "2026-27")] == TO_SETTLE[:4]


def test_a_game_that_cannot_be_read_waits_for_the_next_night(season, monkeypatch):
    def read(game_id):
        if game_id == "0022600100":
            raise PlaysUnread("HTTP 403")
        return PlaysFile([TIP, END], None, AT + timedelta(hours=5))

    result, _ = run(monkeypatch, read)

    assert (result.status, result.records_processed) == (ApiStatus.SUCCESS, len(TO_SETTLE) - 1)
    assert "0022600100" in [game_id for game_id, _ in game_plays.games_to_settle(NIGHT, "2026-27")]


def test_a_run_that_could_read_nothing_fails(season, monkeypatch):
    def refused(game_id):
        raise PlaysUnread("HTTP 403")

    result, asked = run(monkeypatch, refused)

    assert result.status == ApiStatus.ERROR
    assert "HTTP 403" in (result.error or result.message)
    assert len(asked) == len(TO_SETTLE)


def test_a_run_stops_once_the_nba_turns_it_away(season, monkeypatch):
    def read(game_id):
        if game_id != TO_SETTLE[0]:
            raise PlaysRefused("refused (HTTP 403)")

    result, asked = run(monkeypatch, read)

    assert [game_id for game_id, _ in asked] == TO_SETTLE[:4]
    assert (result.status, result.records_processed) == (ApiStatus.SUCCESS, 1)


def test_one_refusal_now_and_then_does_not_stop_it(season, monkeypatch):
    def read(game_id):
        if TO_SETTLE.index(game_id) % 3:
            raise PlaysRefused("refused (HTTP 403)")

    result, asked = run(monkeypatch, read)

    assert (len(asked), result.records_processed) == (len(TO_SETTLE), 2)


def test_a_night_with_nothing_to_read_is_a_quiet_success(integration_db, monkeypatch):
    result, asked = run(monkeypatch, None)

    assert (result.status, asked) == (ApiStatus.SUCCESS, [])


def test_a_long_fill_stops_in_time_and_goes_on_the_next_night(season, monkeypatch):
    monkeypatch.setattr(pipeline, "FILL_SECONDS", -1.0)

    result, asked = run(monkeypatch, None)

    assert (result.status, asked) == (ApiStatus.SUCCESS, [])
