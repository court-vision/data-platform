"""
`services.engine_client`: the two questions this platform asks the pricing engine since step 6a
of "Facts in Python, processing in Rust". The engine builds each morning's live projection and
prices a note tried on a player; this platform decides when to ask and stores the answer. Since
step 6c a morning can be asked for with the season as the engine's model reads it, which is what
the analyst's screen is made from.

There is no Python build behind either question, so what matters here is that an answer is
either the morning asked for, whole, or nothing: a row for another day, a build that was not
sent, a build with no rows, a figure or a timeline run that is not what it should be each make
the whole answer unavailable with a reason, and nothing of it is stored. Never an exception, and
the token never in a log line, whatever the token is.
"""

import json
from datetime import date, datetime
from types import SimpleNamespace

import pytest
import pytz
import requests
import responses
from pydantic import SecretStr

from db.models.nba import PlayerProjection
from services.engine_client import (
    ANALYST,
    HAND,
    MORNING_PATH,
    TRY_PATH,
    Build,
    BuiltMorning,
    EngineClient,
    NoteStands,
    PlayerRead,
    Reading,
    Regular,
    TriedNote,
    engine_client_from_settings,
    note_request,
)

pytestmark = pytest.mark.unit

FEATURES = "http://features.railway.internal:8080"
TOKEN = "features-secret-token"
SEASON = "2026-27"
TODAY = date(2026, 12, 21)
WEMBY, CASTLE = 1641705, 1642264
LINE = {"pts": 24.31, "reb": 10.92, "ast": 3.7, "stl": 1.1, "blk": 3.52, "tov": 3.2, "fgm": 8.8, "fga": 18.4,
        "fg3m": 1.9, "fg3a": 5.6, "ftm": 4.8, "fta": 6.0, "min": 32.4}
TIMELINE = [["2026-12-21", "2026-12-27", 3, 0.0, 32.4, 1.0], ["2026-12-29", "2027-04-11", 51, 0.93, 32.4, 1.0]]


def _row(player: int = WEMBY, **over) -> dict:
    row = {
        "player": player, "season": SEASON, "source": "cv_live", "as_of_date": TODAY.isoformat(), **LINE,
        "projected_gp": 47,
        "raw": {"version": "live-1+status-3", "games": 47.43, "team": "SAS", "rates": {"pts": 0.75031},
                "timeline": TIMELINE, "parts": {"known": {"out_next": True}}, "prior": "cv"},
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
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=_morning([ANALYST, HAND]), status=200)

    built = _client().morning(SEASON, TODAY, [ANALYST, HAND], correlation_id="corr-1")

    (call,) = responses.calls
    assert call.request.headers["Authorization"] == f"Bearer {TOKEN}"
    assert call.request.headers["X-Correlation-ID"] == "corr-1"
    assert json.loads(call.request.body) == {"season": SEASON, "as_of": "2026-12-21", "notes": ["analyst", "hand"]}

    assert built.available and built.reason is None
    assert (built.season, built.as_of, built.version, built.coefficients) == (
        SEASON, TODAY, "live-1+status-3", "live-1")
    assert (built.lines, built.newest_line, built.projected, built.prior, built.statuses, built.status_table) == (
        7933, date(2026, 12, 20), 449, "cv", 61, 3)
    assert set(built.builds) == {ANALYST, HAND}
    hand = built.builds[HAND]
    assert (hand.notes, hand.notes_in_force, hand.analyst_notes, hand.known_absences) == (30, 21, 0, 58)
    assert built.builds[ANALYST].analyst_notes == 7

    # A row is the table's columns: the day a date, the player and his games whole, the rest as sent.
    # It carries no source and no run: whoever stores it says what it is stored under
    row = hand.rows[0]
    assert set(row) == {"player", "season", "as_of_date", "projected_gp", "raw", *PlayerProjection.STAT_KEYS}
    assert (row["player"], row["season"], row["as_of_date"], row["projected_gp"]) == (WEMBY, SEASON, TODAY, 47)
    assert {key: row[key] for key in LINE} == LINE and row["raw"] == _row()["raw"]
    stored = hand.stored_as("cv_live_shadow", "run-7")
    assert [(r["player"], r["source"], r["pipeline_run_id"]) for r in stored] == [
        (WEMBY, "cv_live_shadow", "run-7"), (CASTLE, "cv_live_shadow", "run-7")]
    assert "source" not in row                                  # the build itself is not written on


@responses.activate
def test_a_morning_is_the_one_on_the_notes_written_by_hand_unless_asked_otherwise():
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=_morning(), status=200)
    built = _client().morning(SEASON, TODAY)
    assert json.loads(responses.calls[0].request.body)["notes"] == ["hand"] and set(built.builds) == {HAND}


@pytest.mark.parametrize("kinds", [[], [HAND, HAND], ["plain"], [HAND, "season"]])
def test_a_build_nobody_knows_is_a_mistake_here_not_a_question(kinds):
    with pytest.raises(ValueError, match="kinds"):
        _client().morning(SEASON, TODAY, kinds)


@responses.activate
def test_whole_numbers_may_arrive_as_floats_and_a_read_may_have_found_little():
    """JSON has one kind of number, and a season can have no table adopted and no prior."""
    answer = _morning()
    answer["builds"][HAND] = _build([_row(player=float(WEMBY), projected_gp=47.0)], notes=30.0)
    answer["read"]["lines"] = 7933.0
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=answer, status=200)
    table = _morning()
    table["read"] |= {"newest_line": None, "status_table": None, "prior": None}
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=table, status=200)

    built = _client().morning(SEASON, TODAY)
    (row,) = built.builds[HAND].rows
    assert (row["player"], row["projected_gp"]) == (WEMBY, 47) and isinstance(row["player"], int)
    assert (built.lines, built.builds[HAND].notes) == (7933, 30) and isinstance(built.lines, int)
    bare = _client().morning(SEASON, TODAY)
    assert bare.available and (bare.newest_line, bare.status_table, bare.prior) == (None, None, None)


@responses.activate
@pytest.mark.parametrize("empty", [[HAND], [ANALYST], [ANALYST, HAND]], ids=["hand", "analyst", "both"])
def test_a_build_that_projects_nobody_is_no_morning(empty):
    """Every caller stores a build as the day's projection, replacing what the day held, or reads
    the day off it. One with no rows would empty the day, so no caller is handed one: not the
    build it asked for first, and not the other one of a pair either."""
    answer = _morning([ANALYST, HAND])
    for kind in empty:
        answer["builds"][kind]["rows"] = []
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=answer, status=200)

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


def _no_builds(a):
    del a["builds"]


def _half_a_player(a):
    a["builds"][HAND]["rows"][0]["player"] = 1641705.5


def _player_as_text(a):
    a["builds"][HAND]["rows"][0]["player"] = "1641705"


def _stat_missing(a):
    del a["builds"][HAND]["rows"][1]["blk"]


def _stat_null(a):
    a["builds"][HAND]["rows"][1]["min"] = None


def _stat_as_text(a):
    a["builds"][HAND]["rows"][1]["pts"] = "24.31"


def _stat_true(a):
    a["builds"][HAND]["rows"][1]["pts"] = True


def _no_raw(a):
    a["builds"][HAND]["rows"][0]["raw"] = None


def _no_timeline(a):
    del a["builds"][HAND]["rows"][0]["raw"]["timeline"]


def _no_games(a):
    del a["builds"][HAND]["rows"][0]["raw"]["games"]


def _timeline_not_a_list(a):
    a["builds"][HAND]["rows"][0]["raw"]["timeline"] = {"2026-12-21": 3}


def _run(a, run):
    # its own list: the rows of these answers share one timeline
    a["builds"][HAND]["rows"][1]["raw"] = a["builds"][HAND]["rows"][1]["raw"] | {"timeline": [TIMELINE[0], run]}


def _run_without_its_minutes(a):
    # how the engine's serializer writes a figure it could not work out
    _run(a, ["2026-12-29", "2027-04-11", 51, 0.93, None, 1.0])


def _run_a_field_short(a):
    _run(a, ["2026-12-29", "2027-04-11", 51, 0.93, 32.4])


def _run_a_field_long(a):
    _run(a, ["2026-12-29", "2027-04-11", 51, 0.93, 32.4, 1.0, 0.5])


def _run_that_is_not_a_list(a):
    _run(a, {"first": "2026-12-29", "last": "2027-04-11", "games": 51})


def _run_on_a_day_that_is_not_one(a):
    _run(a, ["2026-12-29", "the end", 51, 0.93, 32.4, 1.0])


def _run_of_half_a_game(a):
    _run(a, ["2026-12-29", "2027-04-11", 50.5, 0.93, 32.4, 1.0])


def _run_with_a_chance_as_text(a):
    _run(a, ["2026-12-29", "2027-04-11", 51, "0.93", 32.4, 1.0])


def _a_count_as_text(a):
    a["builds"][HAND]["notes"] = "30"


def _half_a_line_read(a):
    a["read"]["lines"] = 7933.5


def _rows_not_a_list(a):
    a["builds"][HAND]["rows"] = {"1641705": _row()}


def _no_counts(a):
    del a["builds"][HAND]["known_absences"]


def _no_read(a):
    del a["read"]


def _a_date_that_is_not_one(a):
    a["read"]["newest_line"] = "yesterday"


@responses.activate
@pytest.mark.parametrize("spoil, reason", [
    (_other_season, "features_wrong_morning"),
    (_other_day, "features_wrong_morning"),
    (_row_of_another_day, "features_malformed_response"),
    (_row_of_another_season, "features_malformed_response"),
    (_row_under_another_source, "features_malformed_response"),
    (_build_not_sent, "features_malformed_response"),
    (_no_builds, "features_malformed_response"),
    (_half_a_player, "features_malformed_response"),
    (_player_as_text, "features_malformed_response"),
    (_stat_missing, "features_malformed_response"),
    (_stat_null, "features_malformed_response"),
    (_stat_as_text, "features_malformed_response"),
    (_stat_true, "features_malformed_response"),
    (_no_raw, "features_malformed_response"),
    (_no_timeline, "features_malformed_response"),
    (_timeline_not_a_list, "features_malformed_response"),
    (_run_without_its_minutes, "features_malformed_response"),
    (_run_a_field_short, "features_malformed_response"),
    (_run_a_field_long, "features_malformed_response"),
    (_run_that_is_not_a_list, "features_malformed_response"),
    (_run_on_a_day_that_is_not_one, "features_malformed_response"),
    (_run_of_half_a_game, "features_malformed_response"),
    (_run_with_a_chance_as_text, "features_malformed_response"),
    (_no_games, "features_malformed_response"),
    (_rows_not_a_list, "features_malformed_response"),
    (_no_counts, "features_malformed_response"),
    (_a_count_as_text, "features_malformed_response"),
    (_half_a_line_read, "features_malformed_response"),
    (_no_read, "features_malformed_response"),
    (_a_date_that_is_not_one, "features_malformed_response"),
])
def test_an_answer_that_is_not_the_whole_morning_asked_for_is_no_answer(spoil, reason):
    answer = _morning()
    spoil(answer)
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=answer, status=200)

    built = _client().morning(SEASON, TODAY)

    # Not one good row of it is kept: a caller stores a morning or nothing
    assert built == BuiltMorning.unavailable(reason) and built.builds == {}


@responses.activate
def test_a_figure_that_is_not_finite_is_not_stored():
    """Python reads NaN out of JSON without complaint; the table would then hold it."""
    body = json.dumps(_morning()).replace("24.31", "NaN", 1)
    responses.add(responses.POST, FEATURES + MORNING_PATH, body=body, status=200, content_type="application/json")
    assert _client().morning(SEASON, TODAY) == BuiltMorning.unavailable("features_malformed_response")


@responses.activate
@pytest.mark.parametrize("was, sent", [
    ("24.31", "1" + "0" * 400),         # a stat: a whole number no float holds
    ("24.31", "Infinity"),              # Python's reader takes these three out of JSON
    ("24.31", "-Infinity"),
    ("24.31", "1e999"),                 # and reads this one as infinity
    ("7933", "1e999"),                  # a count the same
    ("7933", "Infinity"),
    ("47.43", "1" + "0" * 400),         # his games in the row's extras
    ("0.93", "Infinity"),               # a run of his timeline
], ids=["a stat too large", "a stat Infinity", "a stat -Infinity", "a stat 1e999", "a count 1e999",
        "a count Infinity", "his games too large", "a run's chance Infinity"])
def test_a_number_no_float_holds_is_a_malformed_answer_not_an_error(was, sent):
    """Checking such a number raises an arithmetic error of its own, which used to get past the
    reader: a run would have died of it, and the editor's preview answered 500."""
    morning = json.dumps(_morning())
    assert was in morning
    responses.add(responses.POST, FEATURES + MORNING_PATH, body=morning.replace(was, sent, 1), status=200,
                  content_type="application/json")
    assert _client().morning(SEASON, TODAY) == BuiltMorning.unavailable("features_malformed_response")

    tried = json.dumps(_tried())
    if was in tried:
        responses.add(responses.POST, FEATURES + TRY_PATH, body=tried.replace(was, sent, 1), status=200,
                      content_type="application/json")
        assert _client().tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(
            "features_malformed_response")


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
    responses.add(responses.POST, FEATURES + MORNING_PATH, status=status, **kwargs)
    responses.add(responses.POST, FEATURES + TRY_PATH, status=status, **kwargs)

    assert _client().morning(SEASON, TODAY) == BuiltMorning.unavailable(reason)
    assert _client().tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(reason)
    assert len(responses.calls) == 2                         # one request each: no retry here, the next tick asks


@responses.activate
@pytest.mark.parametrize("error, reason", [
    (requests.Timeout("read timed out"), "features_timeout"),
    (requests.ConnectionError("refused"), "features_ConnectionError"),
])
def test_a_service_that_cannot_be_reached_is_unavailable_not_raised(error, reason):
    responses.add(responses.POST, FEATURES + MORNING_PATH, body=error)
    responses.add(responses.POST, FEATURES + TRY_PATH, body=error)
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
        def _post(self, *args, **kwargs):
            raise RuntimeError("no route to anywhere")

    client = Broken(FEATURES, TOKEN)
    assert client.morning(SEASON, TODAY) == BuiltMorning.unavailable("features_RuntimeError")
    assert client.tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(
        "features_RuntimeError")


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
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=_morning(reading=_reading()), status=200)

    built = _client().morning(SEASON, TODAY, [HAND], reading=True)

    assert json.loads(responses.calls[0].request.body) == {
        "season": SEASON, "as_of": "2026-12-21", "notes": ["hand"], "reading": True}
    assert built.available and isinstance(built.reading, Reading)
    read = built.reading
    # in the order sent, which is the model's own
    assert list(read.players) == [WEMBY, CASTLE, ROOKIE, UNSIGNED]
    assert read.players[WEMBY] == PlayerRead(
        player_id=WEMBY, team="SAS", games_played=6, usual_minutes=353 / 11,
        last_minutes=(34.0, 32.0, 36.0, 28.0, 33.0), missed_in_a_row=0, not_yet_played=False)
    assert read.players[CASTLE].missed_in_a_row == 2 and read.players[CASTLE].last_minutes == (10.0, 14.0)
    rookie = read.players[ROOKIE]
    assert (rookie.team, rookie.games_played, rookie.last_minutes, rookie.not_yet_played) == ("SAS", 0, (), True)
    assert read.players[UNSIGNED].team is None                  # a player may be read under no team
    assert read.regulars == {
        "SAS": (Regular(WEMBY, 353 / 11, 0, False), Regular(ROOKIE, 22.0, 6, True)),
        "DAL": (),                                              # a team with no regular is still a team
    }
    assert read.games_left == {"SAS": 54, "DAL": 0}
    assert isinstance(read.players[WEMBY].games_played, int) and isinstance(read.games_left["SAS"], int)


@responses.activate
def test_a_morning_asked_without_it_is_asked_as_it_always_was_and_carries_none():
    """The morning pipeline's question, and the answer it stores, are what they were before
    there was a reading: the word is not sent, and one that arrives unasked is not read."""
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=_morning(), status=200)
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=_morning(reading="not asked for"), status=200)

    plain = _client().morning(SEASON, TODAY)
    unasked = _client().morning(SEASON, TODAY, [HAND], reading=False)

    assert "reading" not in json.loads(responses.calls[0].request.body)
    assert "reading" not in json.loads(responses.calls[1].request.body)
    assert plain.available and plain.reading is None
    assert unasked.available and unasked.reading is None


def _no_reading(a):
    del a["reading"]


def _reading_null(a):
    a["reading"] = None


def _a_player_read_twice(a):
    a["reading"]["players"].append(dict(a["reading"]["players"][0]))


def _a_projected_player_left_out(a):
    a["reading"]["players"] = [p for p in a["reading"]["players"] if p["player_id"] != CASTLE]


def _players_by_id(a):
    a["reading"]["players"] = {str(p["player_id"]): p for p in a["reading"]["players"]}


def _read(a, **over):
    a["reading"]["players"][0] = a["reading"]["players"][0] | over


def _no_usual_minutes(a):
    del a["reading"]["players"][0]["usual_minutes"]


def _usual_minutes_null(a):
    _read(a, usual_minutes=None)


def _minutes_as_text(a):
    _read(a, last_minutes=[34.0, 32.0, "36", 28.0, 33.0])


def _minutes_not_a_list(a):
    _read(a, last_minutes=32.6)


def _more_last_games_than_games(a):
    _read(a, games_played=4)


def _fewer_last_games_than_he_has(a):
    _read(a, last_minutes=[28.0, 33.0])


def _six_last_games(a):
    _read(a, last_minutes=[30.0, 34.0, 32.0, 36.0, 28.0, 33.0])


def _half_a_game_played(a):
    _read(a, games_played=5.5)


def _games_below_zero(a):
    a["reading"]["players"][2]["games_played"] = -1


def _a_streak_below_zero(a):
    _read(a, missed_in_a_row=-1)


def _a_streak_as_text(a):
    _read(a, missed_in_a_row="0")


def _yet_to_play_as_a_number(a):
    _read(a, not_yet_played=0)


def _yet_to_play_missing(a):
    del a["reading"]["players"][0]["not_yet_played"]


def _an_empty_team(a):
    _read(a, team="")


def _a_team_as_a_number(a):
    _read(a, team=27)


def _regulars_not_by_team(a):
    a["reading"]["regulars"] = a["reading"]["regulars"]["SAS"]


def _a_teams_regulars_not_a_list(a):
    a["reading"]["regulars"]["SAS"] = {"1641705": a["reading"]["regulars"]["SAS"][0]}


def _a_regular_without_his_minutes(a):
    del a["reading"]["regulars"]["SAS"][0]["usual_minutes"]


def _a_regular_with_a_flag_as_text(a):
    a["reading"]["regulars"]["SAS"][1]["not_yet_played"] = "true"


def _no_games_left(a):
    del a["reading"]["games_left"]


def _half_a_game_left(a):
    a["reading"]["games_left"]["SAS"] = 53.5


def _games_left_below_zero(a):
    a["reading"]["games_left"]["DAL"] = -1


def _games_left_null(a):
    a["reading"]["games_left"]["DAL"] = None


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
    _no_reading, _reading_null, _a_player_read_twice, _a_projected_player_left_out, _players_by_id,
    _no_usual_minutes, _usual_minutes_null, _minutes_as_text, _minutes_not_a_list, _more_last_games_than_games,
    _fewer_last_games_than_he_has, _six_last_games, _half_a_game_played, _games_below_zero, _a_streak_below_zero,
    _a_streak_as_text, _yet_to_play_as_a_number, _yet_to_play_missing, _an_empty_team, _a_team_as_a_number,
    _regulars_not_by_team, _a_teams_regulars_not_a_list, _a_regular_without_his_minutes,
    _a_regular_with_a_flag_as_text, _no_games_left, _half_a_game_left, _games_left_below_zero, _games_left_null,
    _a_regular_listed_twice, _a_regular_of_two_teams, _a_regular_nobody_read,
    _a_regular_of_another_team_than_his_own, _a_regular_read_under_no_team,
    _a_regular_sitting_who_played_by_his_own_record, _a_regular_playing_who_sat_by_his_own_record,
    _a_regular_yet_to_play_in_one_record_only, _a_regular_at_other_minutes_than_his_own,
    _expected_to_play_for_a_team_with_no_games_read, _expected_to_play_for_a_team_with_no_game_left,
    _expected_to_play_under_no_team,
])
def test_a_reading_that_is_not_the_whole_season_asked_for_is_no_answer(spoil):
    """The analyst screens every projected player off the reading, and a read's packet quotes
    it. Half of one would pass players over without a word, so a morning whose reading is
    missing, contradicts itself or leaves out a projected player is no morning at all: its
    rows are not handed on either."""
    answer = _morning(reading=_reading())
    spoil(answer)
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=answer, status=200)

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
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=answer, status=200)

    built = _client().morning(SEASON, TODAY, reading=True)

    assert built.available
    assert built.reading.players[ROOKIE].usual_minutes == as_a_player
    assert built.reading.regulars["SAS"][1].usual_minutes == projected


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
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=answer, status=200)

    built = _client().morning(SEASON, TODAY, reading=True)

    assert built.available and len(built.builds[HAND].rows) == 3
    assert built.reading.games_left["DAL"] == 0 and built.reading.players[UNSIGNED].team is None


@responses.activate
def test_a_reading_covers_the_projected_players_of_every_build_asked_for():
    answer = _morning([ANALYST, HAND], reading=_reading())
    answer["builds"][ANALYST]["rows"] = [_row(), _row(CASTLE), _row(player=1630170)]
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=answer, status=200)
    assert _client().morning(SEASON, TODAY, [ANALYST, HAND], reading=True) == BuiltMorning.unavailable(
        "features_malformed_response")


@responses.activate
def test_a_readings_whole_numbers_may_arrive_as_floats_and_a_figure_no_float_holds_is_malformed():
    answer = _morning(reading=_reading())
    answer["reading"]["players"][0] |= {"player_id": float(WEMBY), "games_played": 6.0, "missed_in_a_row": 0.0}
    answer["reading"]["games_left"]["SAS"] = 54.0
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=answer, status=200)
    body = json.dumps(_morning(reading=_reading())).replace("22.0", "Infinity", 1)
    responses.add(responses.POST, FEATURES + MORNING_PATH, body=body, status=200, content_type="application/json")

    built = _client().morning(SEASON, TODAY, reading=True)
    wemby = built.reading.players[WEMBY]
    assert (wemby.games_played, wemby.missed_in_a_row, built.reading.games_left["SAS"]) == (6, 0, 54)
    assert isinstance(wemby.player_id, int) and isinstance(wemby.games_played, int)
    assert _client().morning(SEASON, TODAY, reading=True) == BuiltMorning.unavailable("features_malformed_response")


# ---- a note tried on ------------------------------------------------------------------------------


@responses.activate
def test_a_note_is_tried_on_one_player_and_both_sides_come_back():
    responses.add(responses.POST, FEATURES + TRY_PATH, json=_tried(), status=200)
    note = note_request(written=datetime(2026, 12, 21, 9, 30), review_date=date(2027, 1, 4),
                        return_date=date(2026, 12, 29))

    tried = _client().tried(SEASON, TODAY, WEMBY, note, analyst_notes=True, correlation_id="corr-2")

    (call,) = responses.calls
    assert call.request.headers["Authorization"] == f"Bearer {TOKEN}"
    assert call.request.headers["X-Correlation-ID"] == "corr-2"
    assert json.loads(call.request.body) == {
        "season": SEASON, "as_of": "2026-12-21", "analyst_notes": True, "player_id": WEMBY,
        "note": {"written": "2026-12-21T09:30:00", "review_date": "2027-01-04", "minutes": None, "usage": None,
                 "out_for_season": False, "return_date": "2026-12-29", "until_date": None, "depends_on": None},
    }
    assert tried.available and (tried.player_id, tried.as_of) == (WEMBY, TODAY)
    assert tried.before.line == LINE and tried.before.games == 47.4321            # his games, unrounded
    assert tried.before.timeline == (
        (date(2026, 12, 21), date(2026, 12, 27), 3, 0.0, 32.4, 1.0),
        (date(2026, 12, 29), date(2027, 4, 11), 51, 0.93, 32.4, 1.0))
    assert tried.after.games == 50.1 and len(tried.after.timeline) == 1
    assert tried.standing == NoteStands(state="in_force", games=True, role=False, reasons=())


@responses.activate
def test_trying_no_note_sends_none_and_a_player_nobody_projects_comes_back_with_neither_side():
    responses.add(responses.POST, FEATURES + TRY_PATH,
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


def _no_line(a):
    del a["before"]["line"]


def _a_stat_short(a):
    a["after"] = a["after"] | {"line": {k: v for k, v in LINE.items() if k != "fta"}}


def _a_run_short(a):
    a["after"] = a["after"] | {"timeline": [["2026-12-21", "2026-12-27", 3, 0.0, 32.4]]}


def _half_a_game(a):
    a["after"] = a["after"] | {"timeline": [["2026-12-21", "2026-12-27", 2.5, 0.0, 32.4, 1.0]]}


def _games_as_text(a):
    a["before"] = a["before"] | {"games": "47"}


def _standing_without_its_state(a):
    del a["standing"]["state"]


def _no_before(a):
    del a["before"]


@responses.activate
@pytest.mark.parametrize("spoil, reason", [
    (_another_player, "features_wrong_morning"),
    (_another_day, "features_wrong_morning"),
    (_one_side, "features_malformed_response"),
    (_no_before, "features_malformed_response"),
    (_no_line, "features_malformed_response"),
    (_a_stat_short, "features_malformed_response"),
    (_a_run_short, "features_malformed_response"),
    (_half_a_game, "features_malformed_response"),
    (_games_as_text, "features_malformed_response"),
    (_standing_without_its_state, "features_malformed_response"),
])
def test_an_answer_about_someone_else_or_half_an_answer_is_no_preview(spoil, reason):
    answer = _tried()
    spoil(answer)
    responses.add(responses.POST, FEATURES + TRY_PATH, json=answer, status=200)
    assert _client().tried(SEASON, TODAY, WEMBY, None, analyst_notes=True) == TriedNote.unavailable(reason)


def test_a_note_is_sent_as_the_wall_clock_it_was_written_at():
    eastern = pytz.timezone("US/Eastern").localize(datetime(2026, 12, 21, 9, 30))
    sent = note_request(written=eastern, review_date=date(2027, 1, 4), minutes=28, usage=1.1, out_for_season=False,
                        until_date=date(2027, 1, 2), depends_on=CASTLE)
    assert sent == {"written": "2026-12-21T09:30:00", "review_date": "2027-01-04", "minutes": 28, "usage": 1.1,
                    "out_for_season": False, "return_date": None, "until_date": "2027-01-02", "depends_on": CASTLE}
    gone = note_request(written=datetime(2026, 12, 21, 9, 30), review_date=date(2027, 1, 4), out_for_season=True)
    assert gone["out_for_season"] is True and gone["return_date"] is None


# ---- what is logged, and the settings ---------------------------------------------------------


@responses.activate
def test_each_question_is_one_log_line_and_the_token_is_in_none():
    lines = []
    client = _client()
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append(("info", e, kw)),
                                  warning=lambda e, **kw: lines.append(("warning", e, kw)))
    responses.add(responses.POST, FEATURES + MORNING_PATH, json=_morning([ANALYST, HAND]), status=200)
    responses.add(responses.POST, FEATURES + MORNING_PATH, body="upstream exploded", status=502)
    responses.add(responses.POST, FEATURES + TRY_PATH, json=_tried(), status=200)
    responses.add(responses.POST, FEATURES + TRY_PATH, json={"error": "player_id is not a player"}, status=400)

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
        def _post(self, *args, **kwargs):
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
    responses.add(responses.POST, FEATURES + MORNING_PATH, body=f"no such token: Bearer {TOKEN}", status=401)
    responses.add(responses.POST, FEATURES + TRY_PATH,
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
    assert client.enabled and client._features_url == FEATURES
    # Without the token, or the address, the service is not asked
    settings.features_token = None
    assert not engine_client_from_settings(settings).enabled
    assert not engine_client_from_settings(SimpleNamespace()).enabled


def test_a_build_keeps_its_rows_out_of_reach_of_whoever_stores_them():
    build = Build.from_answer(_build(), SEASON, TODAY)
    first = build.stored_as("cv_live", "run-1")
    first[0]["pts"] = 0.0
    assert build.rows[0]["pts"] == LINE["pts"] and build.stored_as("cv_live", "run-2")[0]["pipeline_run_id"] == "run-2"
