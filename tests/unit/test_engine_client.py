"""
`services.engine_client`: the two questions this platform asks the pricing engine since step 6a
of "Facts in Python, processing in Rust". The engine builds each morning's live projection and
prices a note tried on a player; this platform decides when to ask and stores the answer.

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
