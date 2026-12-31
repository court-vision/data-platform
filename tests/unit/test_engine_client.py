"""
`services.clients.engine_client`: the two questions this platform asks the pricing engine since step 6a
of "Facts in Python, processing in Rust". The engine builds each morning's live projection and
prices a note tried on a player; this platform decides when to ask and stores the answer. Since
step 6c a morning can be asked for with the season as the engine's model reads it, which is what
the analyst's screen is made from.

There is no Python build behind either question, so what matters here is that an answer is
either the morning asked for, whole, or nothing: a row for another day, a build that was not
sent, a build with no rows, a field that is not what the contract says each make the whole
answer unavailable with a reason, and nothing of it is stored. Never an exception, and the
token never in a log line, whatever the token is.

What each field has to be is the contract's (typestry.features), and typestry tests how strictly
it reads one. Here a spoiled field or two on each route prove that this client reads through it.
"""

import json
from datetime import date
from types import SimpleNamespace

import pytest
import requests
import responses
from pydantic import SecretStr
from typestry import features

from cv_core.db.models.nba import PlayerProjection
from services.clients.engine_client import (
    ANALYST,
    HAND,
    BuiltMorning,
    EngineClient,
    FittedStatuses,
    Reading,
    Standings,
    TriedNote,
    engine_client_from_settings,
    stored_rows,
)

pytestmark = pytest.mark.unit

FEATURES = "http://features.railway.internal:8080"
TOKEN = "features-secret-token"
MORNING, TRY = FEATURES + features.MORNING.path, FEATURES + features.MORNING_TRY.path
STANDING, FIT = FEATURES + features.NOTES_STANDING.path, FEATURES + features.STATUS_FIT.path
SEASON = "2026-27"
TODAY = date(2026, 12, 21)
WEMBY, CASTLE = 1641705, 1642264
LINE = {"pts": 24.31, "reb": 10.92, "ast": 3.7, "stl": 1.1, "blk": 3.52, "tov": 3.2, "fgm": 8.8, "fga": 18.4,
        "fg3m": 1.9, "fg3a": 5.6, "ftm": 4.8, "fta": 6.0, "min": 32.4}
RATES = {stat: 0.1 for stat in LINE if stat != "min"} | {"pts": 0.75031}
PARTS = {"games_played": 24, "season_minutes": 32.1, "recent_minutes": 32.9, "prior_minutes": 31.0, "prior_games": 5.0,
         "missing_so_far": 0.0, "missing_ahead": 3.1, "slope": 0.42, "streak": 0, "not_yet_played": False,
         "team_games_left": 54, "known": {"out_next": True, "out_for_season": False, "return_date": "2026-12-29"}}
TIMELINE = [["2026-12-21", "2026-12-27", 3, 0.0, 32.4, 1.0], ["2026-12-29", "2027-04-11", 51, 0.93, 32.4, 1.0]]


def _row(player: int = WEMBY, **over) -> dict:
    row = {
        "player": player, "season": SEASON, "source": "cv_live", "as_of_date": TODAY.isoformat(), **LINE,
        "projected_gp": 47,
        "raw": {"version": "live-1+status-3", "games": 47.43, "team": "SAS", "rates": RATES,
                "timeline": TIMELINE, "parts": PARTS, "prior": "cv"},
    }
    return row | over


def _build(rows=None, **over) -> dict:
    build = {"rows": [_row(), _row(CASTLE)] if rows is None else rows, "notes": 30, "notes_in_force": 21,
             "analyst_notes": 0, "known_absences": 58}
    return build | over


def _morning(kinds=(HAND,), **over) -> dict:
    answer = {
        "season": SEASON, "as_of": TODAY.isoformat(), "version": "live-1+status-3", "coefficients": "live-1",
        "read": {"lines": 7933, "newest_line": "2026-12-20", "projected": 449, "prior": "cv", "statuses": 61,
                 "status_table": 3, "teams_ahead": 30},
        "builds": {kind: _build(analyst_notes=7 if kind == ANALYST else 0) for kind in kinds},
        "read_ms": 212.5, "build_ms": 48.1,
    }
    return answer | over


def _tried(**over) -> dict:
    side = {"line": LINE, "games": 47.4321, "timeline": TIMELINE}
    answer = {"player_id": WEMBY, "as_of": TODAY.isoformat(), "before": side,
              "after": side | {"games": 50.1, "timeline": TIMELINE[1:]},
              "standing": {"state": "in_force", "games": True, "role": False, "reasons": []},
              "read_ms": 180.0, "build_ms": 3.2}
    return answer | over


def _client() -> EngineClient:
    return EngineClient(features_url=FEATURES + "/", features_token=TOKEN)


# ---- a morning ----------------------------------------------------------------------------------


@responses.activate
def test_a_morning_is_asked_for_by_season_day_and_whose_notes_and_read_as_stored_rows():
    responses.add(responses.POST, MORNING, json=_morning([ANALYST, HAND]), status=200)

    built = _client().morning(SEASON, TODAY, [ANALYST, HAND], correlation_id="corr-1")

    (call,) = responses.calls
    assert call.request.headers["Authorization"] == f"Bearer {TOKEN}"
    assert call.request.headers["X-Correlation-ID"] == "corr-1"
    assert json.loads(call.request.body) == {"season": SEASON, "as_of": "2026-12-21", "notes": ["analyst", "hand"]}

    assert built.available and built.reason is None
    assert (built.version, built.coefficients, built.read) == ("live-1+status-3", "live-1", _morning()["read"])
    assert set(built.builds) == {ANALYST, HAND}
    hand = built.builds[HAND]
    assert (hand["notes"], hand["notes_in_force"], hand["analyst_notes"], hand["known_absences"]) == (30, 21, 0, 58)
    assert built.builds[ANALYST]["analyst_notes"] == 7

    # A row to store is the table's columns: the day a date, the player and his games whole, the
    # rest as sent, under the source and the run of whoever stores it
    stored = stored_rows(hand, "cv_live_shadow", "run-7")
    assert [(r["player"], r["source"], r["pipeline_run_id"]) for r in stored] == [
        (WEMBY, "cv_live_shadow", "run-7"), (CASTLE, "cv_live_shadow", "run-7")]
    row = stored[0]
    assert set(row) == {"player", "season", "source", "as_of_date", "projected_gp", "raw", "pipeline_run_id",
                        *PlayerProjection.STAT_KEYS}
    assert (row["player"], row["season"], row["as_of_date"], row["projected_gp"]) == (WEMBY, SEASON, TODAY, 47)
    assert {key: row[key] for key in LINE} == LINE
    # every key of what is kept beside it, as sent: its runs are the only thing read as tuples
    assert json.loads(json.dumps(row["raw"])) == _row()["raw"]
    assert hand["rows"][0]["source"] == "cv_live"               # the build itself is not written on


@responses.activate
def test_a_morning_is_the_one_on_the_notes_written_by_hand_unless_asked_otherwise():
    responses.add(responses.POST, MORNING, json=_morning(), status=200)
    built = _client().morning(SEASON, TODAY)
    assert json.loads(responses.calls[0].request.body)["notes"] == ["hand"] and set(built.builds) == {HAND}


@pytest.mark.parametrize("kinds", [[], [HAND, HAND]])
def test_no_build_or_one_twice_is_a_mistake_here_not_a_question(kinds):
    with pytest.raises(ValueError, match="kinds"):
        _client().morning(SEASON, TODAY, kinds)


@responses.activate
@pytest.mark.parametrize("empty", [[HAND], [ANALYST], [ANALYST, HAND]], ids=["hand", "analyst", "both"])
def test_a_build_that_projects_nobody_is_no_morning(empty):
    """Every caller stores a build as the day's projection, replacing what the day held, or reads
    the day off it. One with no rows would empty the day, so no caller is handed one: not the
    build it asked for first, and not the other one of a pair either."""
    answer = _morning([ANALYST, HAND])
    for kind in empty:
        answer["builds"][kind]["rows"] = []
    responses.add(responses.POST, MORNING, json=answer, status=200)

    built = _client().morning(SEASON, TODAY, [ANALYST, HAND])

    assert built == BuiltMorning.unavailable("features_empty_build") and built.builds == {}


def _other_season(a):
    a["season"] = "2025-26"


def _other_day(a):
    a["as_of"] = "2026-12-20"


def _row_of_another_day(a):
    a["builds"][HAND]["rows"][1]["as_of_date"] = "2026-12-20"


def _row_of_another_season(a):
    a["builds"][HAND]["rows"][1]["season"] = "2025-26"


def _row_under_another_source(a):
    a["builds"][HAND]["rows"][0]["source"] = "cv_live_shadow"


def _build_not_sent(a):
    a["builds"] = {ANALYST: a["builds"][HAND]}


def _stat_null(a):
    a["builds"][HAND]["rows"][1]["min"] = None


def _run_a_field_short(a):
    # its own list: the rows of these answers share one timeline
    raw = a["builds"][HAND]["rows"][1]["raw"]
    a["builds"][HAND]["rows"][1]["raw"] = raw | {"timeline": [TIMELINE[0], TIMELINE[1][:5]]}


@responses.activate
@pytest.mark.parametrize("spoil, reason", [
    (_other_season, "features_wrong_morning"),
    (_other_day, "features_wrong_morning"),
    (_row_of_another_day, "features_malformed_response"),
    (_row_of_another_season, "features_malformed_response"),
    (_row_under_another_source, "features_malformed_response"),
    (_build_not_sent, "features_malformed_response"),
    (_stat_null, "features_malformed_response"),
    (_run_a_field_short, "features_malformed_response"),
])
def test_an_answer_that_is_not_the_whole_morning_asked_for_is_no_answer(spoil, reason):
    answer = _morning()
    spoil(answer)
    responses.add(responses.POST, MORNING, json=answer, status=200)

    built = _client().morning(SEASON, TODAY)

    # Not one good row of it is kept: a caller stores a morning or nothing
    assert built == BuiltMorning.unavailable(reason) and built.builds == {}


@responses.activate
@pytest.mark.parametrize("status, body, reason", [
    (400, {"error": "season is not a season: 2026"}, "features_http_400"),
    (401, {"error": "unauthorized"}, "features_http_401"),
    (503, {"error": "the morning's reads failed"}, "features_http_503"),
    (502, "upstream exploded", "features_http_502"),
    (200, ["not", "an", "answer"], "features_malformed_response"),
    (200, "<html>", "features_malformed_response"),
])
def test_a_refusal_or_an_answer_that_does_not_parse_is_unavailable_with_the_reason(status, body, reason):
    kwargs = {"json": body} if not isinstance(body, str) else {"body": body}
    responses.add(responses.POST, MORNING, status=status, **kwargs)
    responses.add(responses.POST, TRY, status=status, **kwargs)

    assert _client().morning(SEASON, TODAY) == BuiltMorning.unavailable(reason)
    assert _client().tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(reason)
    assert len(responses.calls) == 2                         # one request each: no retry here, the next tick asks


@responses.activate
@pytest.mark.parametrize("error, reason", [
    (requests.Timeout("read timed out"), "features_timeout"),
    (requests.ConnectionError("refused"), "features_ConnectionError"),
])
def test_a_service_that_cannot_be_reached_is_unavailable_not_raised(error, reason):
    responses.add(responses.POST, MORNING, body=error)
    responses.add(responses.POST, TRY, body=error)
    assert _client().morning(SEASON, TODAY) == BuiltMorning.unavailable(reason)
    assert _client().tried(SEASON, TODAY, WEMBY, None, analyst_notes=False) == TriedNote.unavailable(reason)


@responses.activate
@pytest.mark.parametrize("url, token", [(None, TOKEN), ("", TOKEN), ("  ", TOKEN), (FEATURES, None), (FEATURES, "")])
def test_without_the_service_nothing_is_asked(url, token):
    client = EngineClient(features_url=url, features_token=token)
    assert not client.enabled
    assert client.morning(SEASON, TODAY) == BuiltMorning.unavailable("features_not_configured")
    assert client.tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(
        "features_not_configured")
    assert len(responses.calls) == 0


def test_a_bug_on_the_way_out_is_a_reason_not_a_traceback():
    class Broken(EngineClient):
        def _send(self, *args, **kwargs):
            raise RuntimeError("no route to anywhere")

    client = Broken(FEATURES, TOKEN)
    assert client.morning(SEASON, TODAY) == BuiltMorning.unavailable("features_RuntimeError")
    assert client.tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(
        "features_RuntimeError")


# ---- what a morning was built from -----------------------------------------------------------------

SAVED = {"format": 1, "season": SEASON, "as_of": TODAY.isoformat(), "lines": [[WEMBY, "SAS", "0022600401"]]}


@responses.activate
def test_what_a_morning_was_built_from_is_asked_for_by_name_and_handed_on_whole():
    """The document is the engine's own: whatever is in it is stored as it came."""
    responses.add(responses.POST, MORNING, json=_morning(inputs=SAVED), status=200)

    built = _client().morning(SEASON, TODAY, [HAND], inputs=True)

    assert json.loads(responses.calls[0].request.body) == {
        "season": SEASON, "as_of": "2026-12-21", "notes": ["hand"], "inputs": True}
    assert built.available and built.inputs == SAVED


@responses.activate
def test_a_morning_asked_without_what_it_was_built_from_carries_none():
    responses.add(responses.POST, MORNING, json=_morning(inputs=SAVED), status=200)
    built = _client().morning(SEASON, TODAY)
    assert "inputs" not in json.loads(responses.calls[0].request.body)
    assert built.available and built.inputs is None


@responses.activate
@pytest.mark.parametrize("over", [{}, {"inputs": None}, {"inputs": {}}, {"inputs": [1]}],
                         ids=["absent", "null", "empty", "a_list"])
def test_a_morning_that_does_not_say_what_it_was_built_from_when_asked_is_no_answer(over):
    responses.add(responses.POST, MORNING, json=_morning(**over), status=200)
    built = _client().morning(SEASON, TODAY, [HAND], inputs=True)
    assert built == BuiltMorning.unavailable("features_malformed_response")


# ---- the season as the engine reads it ------------------------------------------------------------

ROOKIE, UNSIGNED = 1650001, 1650002


def _reading(**over) -> dict:
    """Wemby six games in on a 32-minute projection, Castle who sat the last two, a rookie
    projected at 22 minutes who is yet to play, and a player read under no team."""
    reading = {
        "players": [
            {"player_id": WEMBY, "team": "SAS", "games_played": 6, "usual_minutes": 353 / 11,
             "last_minutes": [34.0, 32.0, 36.0, 28.0, 33.0], "missed_in_a_row": 0, "not_yet_played": False},
            {"player_id": CASTLE, "team": "SAS", "games_played": 2, "usual_minutes": 12.0,
             "last_minutes": [10.0, 14.0], "missed_in_a_row": 2, "not_yet_played": False},
            {"player_id": ROOKIE, "team": "SAS", "games_played": 0, "usual_minutes": 22.0,
             "last_minutes": [], "missed_in_a_row": 6, "not_yet_played": True},
            {"player_id": UNSIGNED, "team": None, "games_played": 1, "usual_minutes": 9.5,
             "last_minutes": [9.5], "missed_in_a_row": 0, "not_yet_played": False},
        ],
        "regulars": {
            "SAS": [{"player_id": WEMBY, "usual_minutes": 353 / 11, "missed_in_a_row": 0, "not_yet_played": False},
                    {"player_id": ROOKIE, "usual_minutes": 22.0, "missed_in_a_row": 6, "not_yet_played": True}],
            "DAL": [],
        },
        "games_left": {"SAS": 54, "DAL": 0},
    }
    return reading | over


@responses.activate
def test_the_season_as_the_engine_reads_it_is_asked_for_by_name_and_read_whole():
    responses.add(responses.POST, MORNING, json=_morning(reading=_reading()), status=200)

    built = _client().morning(SEASON, TODAY, [HAND], reading=True)

    assert json.loads(responses.calls[0].request.body) == {
        "season": SEASON, "as_of": "2026-12-21", "notes": ["hand"], "reading": True}
    assert built.available and isinstance(built.reading, Reading)
    read = built.reading
    # in the order sent, which is the model's own
    assert list(read.players) == [WEMBY, CASTLE, ROOKIE, UNSIGNED]
    # each as sent: a player may be read under no team, and a team with no regular is still a team
    assert list(read.players.values()) == _reading()["players"] and read.players[UNSIGNED]["team"] is None
    assert read.regulars == _reading()["regulars"] and read.regulars["DAL"] == []
    assert read.games_left == {"SAS": 54, "DAL": 0}


@responses.activate
def test_a_morning_asked_without_it_is_asked_as_it_always_was_and_carries_none():
    """The morning pipeline's question, and the answer it stores, are what they were before
    there was a reading: the word is not sent, and one that arrives unasked is not handed on."""
    responses.add(responses.POST, MORNING, json=_morning(), status=200)
    responses.add(responses.POST, MORNING, json=_morning(reading=_reading()), status=200)

    plain = _client().morning(SEASON, TODAY)
    unasked = _client().morning(SEASON, TODAY, [HAND], reading=False)

    assert "reading" not in json.loads(responses.calls[0].request.body)
    assert "reading" not in json.loads(responses.calls[1].request.body)
    assert plain.available and plain.reading is None
    assert unasked.available and unasked.reading is None


def _no_reading(a):
    del a["reading"]


def _a_player_read_twice(a):
    a["reading"]["players"].append(dict(a["reading"]["players"][0]))


def _a_projected_player_left_out(a):
    a["reading"]["players"] = [p for p in a["reading"]["players"] if p["player_id"] != CASTLE]


def _read(a, **over):
    a["reading"]["players"][0] = a["reading"]["players"][0] | over


def _more_last_games_than_games(a):
    _read(a, games_played=4)


def _fewer_last_games_than_he_has(a):
    _read(a, last_minutes=[28.0, 33.0])


def _six_last_games(a):
    _read(a, last_minutes=[30.0, 34.0, 32.0, 36.0, 28.0, 33.0])


def _fewer_than_no_games_missed(a):
    # in both of his records, so that they agree
    a["reading"]["players"][0]["missed_in_a_row"] = -1
    a["reading"]["regulars"]["SAS"][0]["missed_in_a_row"] = -1


def _a_regular_without_his_minutes(a):
    del a["reading"]["regulars"]["SAS"][0]["usual_minutes"]


# A regular's record against the same player's own: a read's packet takes the player from the one
# and his teammates from the other


def _a_regular_listed_twice(a):
    a["reading"]["regulars"]["SAS"].append(dict(a["reading"]["regulars"]["SAS"][0]))


def _a_regular_of_two_teams(a):
    a["reading"]["regulars"]["DAL"].append(dict(a["reading"]["regulars"]["SAS"][0]))


def _a_regular_nobody_read(a):
    a["reading"]["regulars"]["SAS"].append(
        {"player_id": 1630170, "usual_minutes": 30.0, "missed_in_a_row": 1, "not_yet_played": False})


def _a_regular_of_another_team_than_his_own(a):
    a["reading"]["regulars"]["DAL"].append(a["reading"]["regulars"]["SAS"].pop(0))


def _a_regular_read_under_no_team(a):
    a["reading"]["players"][2]["team"] = None


def _a_regular_sitting_who_played_by_his_own_record(a):
    a["reading"]["regulars"]["SAS"][0]["missed_in_a_row"] = 2


def _a_regular_playing_who_sat_by_his_own_record(a):
    a["reading"]["regulars"]["SAS"][1]["missed_in_a_row"] = 0


def _a_regular_yet_to_play_in_one_record_only(a):
    a["reading"]["regulars"]["SAS"][1]["not_yet_played"] = False


def _a_regular_at_other_minutes_than_his_own(a):
    a["reading"]["regulars"]["SAS"][0]["usual_minutes"] = 30.0


# A build's rows against the reading: the row says how many games he is expected to play


def _expected_to_play_for_a_team_with_no_games_read(a):
    del a["reading"]["games_left"]["SAS"]


def _expected_to_play_for_a_team_with_no_game_left(a):
    a["reading"]["games_left"]["SAS"] = 0


def _expected_to_play_under_no_team(a):
    a["reading"]["players"][1]["team"] = None


@responses.activate
@pytest.mark.parametrize("spoil", [
    _no_reading, _a_player_read_twice, _a_projected_player_left_out, _more_last_games_than_games,
    _fewer_last_games_than_he_has, _six_last_games, _fewer_than_no_games_missed, _a_regular_without_his_minutes,
    _a_regular_listed_twice,
    _a_regular_of_two_teams, _a_regular_nobody_read, _a_regular_of_another_team_than_his_own,
    _a_regular_read_under_no_team, _a_regular_sitting_who_played_by_his_own_record,
    _a_regular_playing_who_sat_by_his_own_record, _a_regular_yet_to_play_in_one_record_only,
    _a_regular_at_other_minutes_than_his_own, _expected_to_play_for_a_team_with_no_games_read,
    _expected_to_play_for_a_team_with_no_game_left, _expected_to_play_under_no_team,
])
def test_a_reading_that_is_not_the_whole_season_asked_for_is_no_answer(spoil):
    """The analyst screens every projected player off the reading, and a read's packet quotes
    it. Half of one would pass players over without a word, so a morning whose reading is
    missing, contradicts itself or leaves out a projected player is no morning at all: its
    rows are not handed on either."""
    answer = _morning(reading=_reading())
    spoil(answer)
    responses.add(responses.POST, MORNING, json=answer, status=200)

    built = _client().morning(SEASON, TODAY, [HAND], reading=True)

    assert built == BuiltMorning.unavailable("features_malformed_response")
    assert built.builds == {} and built.reading is None


@responses.activate
def test_a_regular_yet_to_play_may_sit_a_last_bit_from_his_own_record():
    """The engine files a regular who is yet to play at his projection's minutes, and reads him
    as a player at five games of them over five. Those are the same level and not always the
    same float, so the last bit is not a contradiction."""
    projected = 25.61
    as_a_player = (0.0 + 5.0 * projected) / (0 + 5.0)
    assert as_a_player != projected and abs(as_a_player - projected) < 1e-12
    answer = _morning(reading=_reading())
    answer["reading"]["players"][2]["usual_minutes"] = as_a_player
    answer["reading"]["regulars"]["SAS"][1]["usual_minutes"] = projected
    responses.add(responses.POST, MORNING, json=answer, status=200)

    built = _client().morning(SEASON, TODAY, reading=True)

    assert built.available
    assert built.reading.players[ROOKIE]["usual_minutes"] == as_a_player
    assert built.reading.regulars["SAS"][1]["usual_minutes"] == projected


@responses.activate
def test_a_player_expected_to_play_no_game_needs_no_team_and_no_game_left():
    """Only a player a build expects to play has to be on a team with a game ahead: one it
    expects nothing of may be read under no team, or on a team whose season is over."""
    done = _row(CASTLE)
    done["raw"] = done["raw"] | {"games": 0.0}
    gone = _row(UNSIGNED)
    gone["raw"] = gone["raw"] | {"games": 0.0, "team": None}
    answer = _morning(reading=_reading())
    answer["builds"][HAND]["rows"] = [_row(), done, gone]
    answer["reading"]["players"][1]["team"] = "DAL"             # no game left, and no regular of it
    responses.add(responses.POST, MORNING, json=answer, status=200)

    built = _client().morning(SEASON, TODAY, reading=True)

    assert built.available and len(built.builds[HAND]["rows"]) == 3
    assert built.reading.games_left["DAL"] == 0 and built.reading.players[UNSIGNED]["team"] is None


@responses.activate
def test_a_reading_covers_the_projected_players_of_every_build_asked_for():
    answer = _morning([ANALYST, HAND], reading=_reading())
    answer["builds"][ANALYST]["rows"] = [_row(), _row(CASTLE), _row(player=1630170)]
    responses.add(responses.POST, MORNING, json=answer, status=200)
    assert _client().morning(SEASON, TODAY, [ANALYST, HAND], reading=True) == BuiltMorning.unavailable(
        "features_malformed_response")


# ---- a note tried on ------------------------------------------------------------------------------


@responses.activate
def test_a_note_is_tried_on_one_player_and_both_sides_come_back():
    responses.add(responses.POST, TRY, json=_tried(), status=200)
    note = {"written": "2026-12-21T09:30:00", "review_date": "2027-01-04", "return_date": "2026-12-29"}

    tried = _client().tried(SEASON, TODAY, WEMBY, note, analyst_notes=True, correlation_id="corr-2")

    (call,) = responses.calls
    assert call.request.headers["Authorization"] == f"Bearer {TOKEN}"
    assert call.request.headers["X-Correlation-ID"] == "corr-2"
    assert json.loads(call.request.body) == {
        "season": SEASON, "as_of": "2026-12-21", "analyst_notes": True, "player_id": WEMBY,
        "note": note,
    }
    assert tried.available and (tried.player_id, tried.as_of) == (WEMBY, TODAY)
    assert tried.before["line"] == LINE and tried.before["games"] == 47.4321      # his games, unrounded
    assert tried.before["timeline"] == [tuple(run) for run in TIMELINE]
    assert tried.after["games"] == 50.1 and len(tried.after["timeline"]) == 1
    assert tried.standing == {"state": "in_force", "games": True, "role": False, "reasons": []}


@responses.activate
def test_trying_no_note_sends_none_and_a_player_nobody_projects_comes_back_with_neither_side():
    responses.add(responses.POST, TRY,
                  json=_tried(before=None, after=None, standing=None), status=200)

    tried = _client().tried(SEASON, TODAY, WEMBY, None, analyst_notes=False)

    body = json.loads(responses.calls[0].request.body)
    assert body["note"] is None and body["analyst_notes"] is False
    # An answer, not a failure: the page says he is not in the projection
    assert tried.available and (tried.before, tried.after, tried.standing) == (None, None, None)


def _another_player(a):
    a["player_id"] = CASTLE


def _another_day(a):
    a["as_of"] = "2026-12-20"


def _one_side(a):
    a["after"] = None


def _a_stat_short(a):
    a["after"] = a["after"] | {"line": {k: v for k, v in LINE.items() if k != "fta"}}


@responses.activate
@pytest.mark.parametrize("spoil, reason", [
    (_another_player, "features_wrong_morning"),
    (_another_day, "features_wrong_morning"),
    (_one_side, "features_malformed_response"),
    (_a_stat_short, "features_malformed_response"),
])
def test_an_answer_about_someone_else_or_half_an_answer_is_no_preview(spoil, reason):
    answer = _tried()
    spoil(answer)
    responses.add(responses.POST, TRY, json=answer, status=200)
    assert _client().tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(reason)


# ---- how stored notes stand, and the chance behind a status -----------------------------------------


HOLDS = {"state": "in_force", "games": True, "role": False, "reasons": []}
SPENT = {"state": "ended", "games": False, "role": False, "reasons": ["he played on 2026-12-20"]}
ASKED: list[features.AskedNote] = [
    {"player_id": pid, "note": {"written": "2026-12-19T09:30:00", "review_date": "2027-01-04",
                                "return_date": "2026-12-29"}} for pid in (WEMBY, CASTLE)]


@responses.activate
def test_notes_are_told_how_they_stand_in_the_order_they_were_asked_about():
    responses.add(responses.POST, STANDING, json={"as_of": TODAY.isoformat(), "standings": [HOLDS, SPENT]}, status=200)

    told = _client().standings(SEASON, TODAY, ASKED, correlation_id="corr-3")

    (call,) = responses.calls
    assert call.request.headers["X-Correlation-ID"] == "corr-3"
    assert json.loads(call.request.body) == {"season": SEASON, "as_of": "2026-12-21", "notes": ASKED}
    assert told.available and told.standings == (HOLDS, SPENT)


@responses.activate
@pytest.mark.parametrize("answer, reason", [
    ({"as_of": "2026-12-20", "standings": [HOLDS, SPENT]}, "features_wrong_morning"),
    ({"as_of": "2026-12-21", "standings": [HOLDS]}, "features_partial_answer"),
    ({"as_of": "2026-12-21", "standings": [HOLDS, {**SPENT, "games": None}]}, "features_malformed_response"),
], ids=["another day", "one note short", "a note half told"])
def test_an_answer_that_is_not_about_every_note_asked_is_none(answer, reason):
    responses.add(responses.POST, STANDING, json=answer, status=200)
    assert _client().standings(SEASON, TODAY, ASKED) == Standings.unavailable(reason)


@responses.activate
def test_with_no_note_there_is_nothing_to_ask():
    assert _client().standings(SEASON, TODAY, []) == Standings(available=True) and not responses.calls


SAMPLES: list[features.StatusSample] = [
    {"player_id": pid, "game_date": "2026-12-20", "status": "questionable", "played": played}
    for pid, played in ((WEMBY, True), (CASTLE, False))]
FITTED = {"chances": {"regular": {}, "other": {}},
          "samples": {"regular": {"questionable": {"players": 2, "played": 1}}, "other": {}},
          "test_players": 0, "brier_fixed": None, "brier_fitted": None, "adopted": False}


@responses.activate
def test_the_chance_behind_a_status_is_fitted_on_the_samples_sent():
    responses.add(responses.POST, FIT, json=FITTED, status=200)
    fitted = _client().status_fit(SAMPLES)
    assert json.loads(responses.calls[0].request.body) == {"samples": SAMPLES}
    assert fitted.available and fitted.fit == FITTED


@responses.activate
def test_a_fit_on_other_samples_than_the_ones_sent_is_none():
    responses.add(responses.POST, FIT, json=FITTED, status=200)
    assert _client().status_fit(SAMPLES[:1]) == FittedStatuses.unavailable("features_partial_answer")


# ---- what is logged, and the settings ---------------------------------------------------------


@responses.activate
def test_each_question_is_one_log_line_and_the_token_is_in_none():
    lines = []
    client = _client()
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append(("info", e, kw)),
                                  warning=lambda e, **kw: lines.append(("warning", e, kw)))
    responses.add(responses.POST, MORNING, json=_morning([ANALYST, HAND]), status=200)
    responses.add(responses.POST, MORNING, body="upstream exploded", status=502)
    responses.add(responses.POST, TRY, json=_tried(), status=200)
    responses.add(responses.POST, TRY, json={"error": "player_id is not a player"}, status=400)

    client.morning(SEASON, TODAY, [ANALYST, HAND])
    client.morning(SEASON, TODAY)
    client.tried(SEASON, TODAY, WEMBY, None, analyst_notes=True)
    client.tried(SEASON, TODAY, WEMBY, {"written": "2026-12-21T09:30:00"}, analyst_notes=False)

    assert [(level, event) for level, event, _ in lines] == [
        ("info", "engine_morning"), ("warning", "engine_morning"),
        ("info", "engine_note_tried"), ("warning", "engine_note_tried")]
    built, failed, tried, refused = (fields for _, _, fields in lines)
    assert (built["available"], built["notes"], built["players"], built["version"]) == (
        True, ["analyst", "hand"], {"analyst": 2, "hand": 2}, "live-1+status-3")
    assert (built["read_ms"], built["build_ms"], built["status_code"]) == (212.5, 48.1, 200)
    assert (failed["available"], failed["reason"], failed["error"], failed["status_code"]) == (
        False, "features_http_502", "upstream exploded", 502)
    assert (tried["available"], tried["projected"], tried["note"], tried["analyst_notes"]) == (True, True, False, True)
    assert (refused["reason"], refused["note"], refused["status_code"]) == ("features_http_400", True, 400)
    assert "player_id is not a player" in refused["error"]
    assert TOKEN not in repr(lines)


@responses.activate
@pytest.mark.parametrize("token", [
    "features-secret-token\n", "features-secret\r\n-token", "\nfeatures-secret-token", "features-secret-tok\u2026",
], ids=["a line break after it", "one inside it", "one before it", "a character no header holds"])
def test_a_token_no_header_can_carry_is_not_sent_and_not_quoted(token):
    """The libraries refuse such a header by quoting it whole, and one of them with a plain
    ValueError that is nobody's transport error: the token would be in the warning."""
    lines = []
    client = EngineClient(features_url=FEATURES, features_token=token)
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append(kw), warning=lambda e, **kw: lines.append(kw))

    assert client.morning(SEASON, TODAY) == BuiltMorning.unavailable("features_token_malformed")
    assert client.tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(
        "features_token_malformed")

    assert len(responses.calls) == 0
    assert [line["error"] for line in lines] == [None, None]
    assert "secret" not in repr(lines)


def test_a_failure_nobody_expected_is_logged_by_its_type_alone():
    """What it says could quote anything it was handed, the header included."""
    class Broken(EngineClient):
        def _send(self, *args, **kwargs):
            raise ValueError(f"Invalid header value b'Bearer {TOKEN}'")

    lines = []
    client = Broken(FEATURES, TOKEN)
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append(kw), warning=lambda e, **kw: lines.append(kw))

    assert client.morning(SEASON, TODAY) == BuiltMorning.unavailable("features_ValueError")
    assert client.tried(SEASON, TODAY, WEMBY, None, analyst_notes=False) == TriedNote.unavailable(
        "features_ValueError")
    assert [(line["reason"], line["error"]) for line in lines] == [("features_ValueError", None)] * 2
    assert TOKEN not in repr(lines)


@responses.activate
def test_a_service_that_quotes_the_token_back_is_not_quoted_in_the_log():
    lines = []
    client = _client()
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append(kw), warning=lambda e, **kw: lines.append(kw))
    responses.add(responses.POST, MORNING, body=f"no such token: Bearer {TOKEN}", status=401)
    responses.add(responses.POST, TRY,
                  body=requests.ConnectionError(f"reset while sending Authorization: Bearer {TOKEN}"))

    assert client.morning(SEASON, TODAY) == BuiltMorning.unavailable("features_http_401")
    assert client.tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(
        "features_ConnectionError")

    assert [line["error"] for line in lines] == [
        "no such token: Bearer [token]", "reset while sending Authorization: Bearer [token]"]
    assert TOKEN not in repr(lines)


def test_from_settings_reads_the_features_address_and_token():
    settings = SimpleNamespace(features_server_endpoint=FEATURES + "/", features_token=SecretStr(TOKEN))
    client = engine_client_from_settings(settings)
    assert client.enabled and client._base_url == FEATURES
    # Without the token, or the address, the service is not asked
    settings.features_token = None
    assert not engine_client_from_settings(settings).enabled
    assert not engine_client_from_settings(SimpleNamespace()).enabled


def test_a_build_keeps_its_rows_out_of_reach_of_whoever_stores_them():
    build = _build()
    first = stored_rows(build, "cv_live", "run-1")
    first[0]["pts"] = 0.0
    assert build["rows"][0]["pts"] == LINE["pts"]
    assert stored_rows(build, "cv_live", "run-2")[0]["pipeline_run_id"] == "run-2"
