"""
`services.engine_client`: the third question, asked since step 6b of "Facts in Python, processing
in Rust". The pricing engine works out the projection of the season ahead; this platform sends
everything it is built from and stores, or shows, what comes back.

There is no Python build behind it, so what matters here is that the question carries every fact
in the order it was read, and that an answer is either the whole league asked about or nothing:
an answer for another season, one that leaves a rostered player unnamed or names one twice, a line
with a stat missing or a figure that is not a number each make it unavailable with a reason.
Never an exception, and the token never in a log line.
"""

import copy
import json
from types import SimpleNamespace

import pytest
import requests
import responses

from fits.projection_model import project_breakdown
from services.engine_client import PRESEASON_PATH, BuiltPreseason, EngineClient, preseason_request
from services.projection_inputs import load_coefficients
from services.projection_shapes import LINE_KEYS, RATE_KEYS, Adjustment, Coefficients, EspnLine, HistoryRow
from tests import engine_standin

pytestmark = pytest.mark.unit

FEATURES = "http://features.railway.internal:8080"
TOKEN = "features-secret-token"
WEMBY, CASTLE, ROOKIE, NOBODY, RETIRED = 1641705, 1642264, 7, 99, 55
TARGET = 2026
FLAT = Coefficients(curve={"exp1": {"pts": 1.1, "MPG": 1.05, "n": 212}}, gp_beta=[0.72, 0, 0, 0, 0, 0, 0, 0, 0],
                    weights=(7, 2, 1), reg_minutes=0.0, reg_games=0.0, gp_shrink=0.0, espn_weight=0.5,
                    version="test-1")
PER_MINUTE = {"pts": 0.75, "reb": 0.34, "ast": 0.12, "stl": 0.03, "blk": 0.11, "tov": 0.1, "fgm": 0.27,
              "fga": 0.57, "fg3m": 0.06, "fg3a": 0.17, "ftm": 0.15, "fta": 0.18, "oreb": 0.07, "dreb": 0.27}


def _season(player_id: int, season: int, gp: int = 70, mpg: float = 30.0, age=None, from_year=None,
            scale: float = 1.0) -> HistoryRow:
    minutes = gp * mpg
    totals = {key: rate * scale * minutes for key, rate in PER_MINUTE.items()} | {"dd2": 0.4 * gp, "td3": 2.0}
    return HistoryRow(player_id=player_id, season=season, gp=gp, minutes=minutes, totals=totals, age=age,
                      from_year=from_year)


def _espn(pts: float, minutes=32.0, games=70.0) -> EspnLine:
    return EspnLine(per_game={key: 1.0 for key in LINE_KEYS} | {"pts": pts}, minutes=minutes, games=games)


def _league() -> dict:
    """A league with one of each kind: two veterans (one with three seasons and an ESPN line, one
    in his second year), a rookie ESPN alone projects, a player nobody knows anything of, and a
    retired one whose seasons are still on file."""
    return {
        "history": {
            # in the order the table gave them: Castle's one season comes before Wembanyama's three
            CASTLE: [_season(CASTLE, 2025, gp=81, mpg=26.5, age=21.0, from_year=2025, scale=0.6)],
            WEMBY: [_season(WEMBY, 2025, gp=46, mpg=33.2, age=22.0, from_year=2023),
                    _season(WEMBY, 2023, gp=71, mpg=29.7, age=20.0, from_year=2023, scale=0.9),
                    _season(WEMBY, 2024, gp=46, mpg=33.2, age=21.0, from_year=2023)],
            RETIRED: [_season(RETIRED, 2024, gp=20, mpg=12.0, age=38.0, from_year=2008, scale=0.4)],
        },
        "espn": {ROOKIE: _espn(14.5, minutes=28.0, games=None), WEMBY: _espn(26.0, minutes=34.0)},
        "adjustments": {
            WEMBY: Adjustment(id=41, minutes=35.0, games=None, games_available=41.0, usage=1.05, rates={"blk": 1.1}),
        },
        "roster": {WEMBY, CASTLE, ROOKIE, NOBODY},
    }


def _ask(client: EngineClient, league: dict, coeffs: Coefficients = FLAT, **kwargs) -> BuiltPreseason:
    return client.preseason(TARGET, coeffs, league["history"], league["espn"], league["adjustments"],
                            league["roster"], **kwargs)


def _answer(league: dict, coeffs: Coefficients = FLAT) -> dict:
    """What the engine answers for the league: the stand-in's answer, as the wire carries it."""
    request = preseason_request(TARGET, coeffs, league["history"], league["espn"], league["adjustments"],
                                league["roster"])
    return json.loads(json.dumps(engine_standin.preseason_answer(json.loads(json.dumps(request)))))


def _client() -> EngineClient:
    return EngineClient(features_url=FEATURES + "/", features_token=TOKEN)


# ---- the question ---------------------------------------------------------------------------------


@responses.activate
def test_the_question_carries_every_fact_in_the_order_it_was_read():
    league = _league()
    responses.add(responses.POST, FEATURES + PRESEASON_PATH, json=_answer(league), status=200)

    built = _ask(_client(), league, correlation_id="corr-6b")

    (call,) = responses.calls
    assert call.request.headers["Authorization"] == f"Bearer {TOKEN}"
    assert call.request.headers["X-Correlation-ID"] == "corr-6b"
    sent = json.loads(call.request.body)
    assert set(sent) == {"target", "coefficients", "history", "espn", "adjustments", "roster"}
    assert sent["target"] == 2026
    # The coefficients go as the fitted file names them, with whatever else a curve step holds
    assert sent["coefficients"] == {
        "version": "test-1", "curve": {"exp1": {"pts": 1.1, "MPG": 1.05, "n": 212}},
        "gp_beta": [0.72, 0, 0, 0, 0, 0, 0, 0, 0], "weights": [7, 2, 1], "reg_minutes": 0.0, "reg_games": 0.0,
        "gp_mean": FLAT.gp_mean, "gp_shrink": 0.0, "espn_weight": 0.5, "rookie_gp_mean": FLAT.rookie_gp_mean,
    }
    # History in read order: a role cell's seasons are added up in it, and sums follow their order
    assert [(row["player_id"], row["season"]) for row in sent["history"]] == [
        (CASTLE, 2025), (WEMBY, 2025), (WEMBY, 2023), (WEMBY, 2024), (RETIRED, 2024)]
    first = sent["history"][0]
    assert set(first) == {"player_id", "season", "gp", "minutes", "totals", "age", "from_year"}
    assert (first["gp"], first["minutes"], first["age"], first["from_year"]) == (81, 81 * 26.5, 21.0, 2025)
    assert set(first["totals"]) == set(RATE_KEYS) | {"dd2", "td3"}
    assert sent["espn"] == [
        {"player_id": ROOKIE, "per_game": {key: 1.0 for key in LINE_KEYS} | {"pts": 14.5}, "minutes": 28.0,
         "games": None},
        {"player_id": WEMBY, "per_game": {key: 1.0 for key in LINE_KEYS} | {"pts": 26.0}, "minutes": 34.0,
         "games": 70.0},
    ]
    assert sent["adjustments"] == [{"player_id": WEMBY, "id": 41, "minutes": 35.0, "games": None,
                                    "games_available": 41.0, "usage": 1.05, "rates": {"blk": 1.1}}]
    # Everybody in the league now, once, lowest id first; the retired player is not one of them
    assert sent["roster"] == [ROOKIE, NOBODY, WEMBY, CASTLE]

    assert built.available and built.reason is None and built.version == "test-1"
    assert [line.player_id for line in built.breakdowns] == [ROOKIE, WEMBY, CASTLE]
    assert built.skipped == (NOBODY,)
    assert [line.player_id for line in built.projections] == [ROOKIE, WEMBY, CASTLE]


def test_a_change_being_tried_goes_without_an_id_and_with_no_rates():
    league = _league() | {"adjustments": {CASTLE: Adjustment(id=None, minutes=30.0, rates=None)}}
    sent = preseason_request(TARGET, FLAT, league["history"], league["espn"], league["adjustments"],
                             [WEMBY, CASTLE, WEMBY])
    assert sent["adjustments"] == [{"player_id": CASTLE, "id": None, "minutes": 30.0, "games": None,
                                    "games_available": None, "usage": None, "rates": {}}]
    assert sent["roster"] == [WEMBY, CASTLE]


# ---- the answer -----------------------------------------------------------------------------------


def _same(ours, theirs) -> None:
    """One stage read off the answer is the model's own, to the last bit."""
    assert (ours is None) == (theirs is None)
    if theirs is not None:
        assert (ours.player_id, ours.minutes, ours.games, ours.dd_rate, ours.td_rate) == (
            theirs.player_id, theirs.minutes, theirs.games, theirs.dd_rate, theirs.td_rate)
        assert ours.per_game == theirs.per_game and list(ours.per_game) == list(theirs.per_game)
        assert ours.line() == theirs.line()


@pytest.mark.parametrize("coeffs", [FLAT, load_coefficients()], ids=["flat", "fitted"])
def test_an_answer_is_read_back_as_the_models_own_breakdowns(coeffs):
    """Through the wire and back nothing is lost: the stand-in answers with the Python model, so
    what the client hands its callers must be what that model works out here."""
    league = _league()
    engine = engine_standin.PythonEngine()

    built = _ask(engine, league, coeffs)

    model = project_breakdown(TARGET, league["history"], league["espn"], league["adjustments"], league["roster"],
                              coeffs)
    assert built.available and len(built.breakdowns) == len(model) == 3
    for ours, theirs in zip(built.breakdowns, model):
        assert ours.player_id == theirs.player_id and ours.espn is theirs.espn
        _same(ours.statistical, theirs.statistical)
        _same(ours.blended, theirs.blended)
        _same(ours.final, theirs.final)
        # what the stored row and the page read off the published line
        for key in ("age", "seasons", "espn_weight", "adjustment_id", "version"):
            assert ours.final.components.get(key) == theirs.final.components.get(key), key
        assert ours.blended.components.get("espn_weight") == theirs.blended.components.get("espn_weight")

    rookie, wemby, castle = built.breakdowns
    # A rookie is ESPN's line as it is: no line of his own, twelve stats, nothing of his history
    assert rookie.statistical is None and set(rookie.final.per_game) == set(LINE_KEYS)
    assert rookie.final.components == {"age": None, "seasons": None, "espn_weight": 1.0, "adjustment_id": None,
                                       "version": coeffs.version}
    # A veteran nobody at ESPN projects is his own line, all fourteen stats of it
    assert castle.espn is None and set(castle.final.per_game) == set(RATE_KEYS)
    assert castle.final.components["seasons"] == [2025] and castle.final.components["espn_weight"] == 0.0
    # The adjusted one: the blend under it, the saved row's id on the published line only
    assert wemby.final.minutes == 35.0 and wemby.blended.minutes != 35.0
    assert wemby.final.components["adjustment_id"] == 41 and "adjustment_id" not in wemby.blended.components
    assert wemby.final.components["seasons"] == [2023, 2024, 2025]
    assert "version" not in wemby.blended.components and "espn_weight" not in wemby.statistical.components


@responses.activate
def test_whole_numbers_may_arrive_as_floats():
    league = _league()
    answer = _answer(league)
    answer["target"] = 2026.0
    answer["skipped"] = [float(NOBODY)]
    for player in answer["players"]:
        player["player_id"] = float(player["player_id"])
        if player["seasons"] is not None:
            player["seasons"] = [float(season) for season in player["seasons"]]
    responses.add(responses.POST, FEATURES + PRESEASON_PATH, json=answer, status=200)

    built = _ask(_client(), league)

    assert built.available and [line.player_id for line in built.breakdowns] == [ROOKIE, WEMBY, CASTLE]
    assert all(isinstance(line.player_id, int) for line in built.breakdowns)
    assert built.breakdowns[1].final.components["seasons"] == [2023, 2024, 2025] and built.skipped == (NOBODY,)


def _another_season(a):
    a["target"] = 2027


def _other_coefficients(a):
    a["version"] = "test-2"


def _a_player_left_out(a):
    del a["players"][1]


def _a_player_twice(a):
    a["players"].insert(1, copy.deepcopy(a["players"][1]))


def _players_out_of_order(a):
    a["players"].reverse()


def _a_stranger(a):
    a["players"].append(copy.deepcopy(a["players"][0]) | {"player_id": 2_000_000})


def _projected_and_skipped(a):
    a["skipped"].append(CASTLE)


def _nobody_skipped(a):
    a["skipped"] = []


def _a_stranger_skipped(a):
    a["skipped"].append(123)


def _a_stat_short(a):
    del a["players"][2]["final"]["per_game"]["blk"]


def _a_stat_too_many(a):
    a["players"][2]["final"]["per_game"]["vibes"] = 1.0


def _a_rookie_with_another_stat(a):
    line = a["players"][0]["final"]["per_game"]
    line["oreb"] = line.pop("pts")


def _a_stat_null(a):
    a["players"][2]["blended"]["per_game"]["pts"] = None


def _a_stat_as_text(a):
    a["players"][2]["statistical"]["per_game"]["pts"] = "24.3"


def _a_stat_true(a):
    a["players"][0]["final"]["per_game"]["stl"] = True


def _a_line_that_is_a_list(a):
    a["players"][1]["final"]["per_game"] = [1.0] * 14


def _no_minutes(a):
    del a["players"][1]["final"]["minutes"]


def _games_null(a):
    a["players"][1]["blended"]["games"] = None


def _no_double_doubles(a):
    del a["players"][2]["final"]["dd_rate"]


def _no_final(a):
    a["players"][0]["final"] = None


def _no_blend(a):
    del a["players"][0]["blended"]


def _no_word_on_his_own_line(a):
    del a["players"][0]["statistical"]


def _half_a_player(a):
    a["players"][0]["player_id"] = 7.5


def _a_player_as_text(a):
    a["players"][0]["player_id"] = "7"


def _an_age_as_text(a):
    a["players"][2]["age"] = "22"


def _half_a_season(a):
    a["players"][2]["seasons"] = [2024.5]


def _a_weight_as_text(a):
    a["players"][2]["espn_weight"] = "half"


def _half_an_adjustment(a):
    a["players"][2]["adjustment_id"] = 41.5


def _players_not_a_list(a):
    a["players"] = {"7": a["players"][0]}


def _no_players(a):
    del a["players"]


def _no_skipped(a):
    del a["skipped"]


def _skipped_as_text(a):
    a["skipped"] = [str(NOBODY)]


def _no_target(a):
    del a["target"]


@responses.activate
@pytest.mark.parametrize("spoil, reason", [
    (_another_season, "features_wrong_season"),
    (_other_coefficients, "features_wrong_season"),
    (_a_player_left_out, "features_partial_answer"),
    (_a_player_twice, "features_partial_answer"),
    (_players_out_of_order, "features_partial_answer"),
    (_a_stranger, "features_partial_answer"),
    (_projected_and_skipped, "features_partial_answer"),
    (_nobody_skipped, "features_partial_answer"),
    (_a_stranger_skipped, "features_partial_answer"),
    (_a_stat_short, "features_malformed_response"),
    (_a_stat_too_many, "features_malformed_response"),
    (_a_rookie_with_another_stat, "features_malformed_response"),
    (_a_stat_null, "features_malformed_response"),
    (_a_stat_as_text, "features_malformed_response"),
    (_a_stat_true, "features_malformed_response"),
    (_a_line_that_is_a_list, "features_malformed_response"),
    (_no_minutes, "features_malformed_response"),
    (_games_null, "features_malformed_response"),
    (_no_double_doubles, "features_malformed_response"),
    (_no_final, "features_malformed_response"),
    (_no_blend, "features_malformed_response"),
    (_no_word_on_his_own_line, "features_malformed_response"),
    (_half_a_player, "features_malformed_response"),
    (_a_player_as_text, "features_malformed_response"),
    (_an_age_as_text, "features_malformed_response"),
    (_half_a_season, "features_malformed_response"),
    (_a_weight_as_text, "features_malformed_response"),
    (_half_an_adjustment, "features_malformed_response"),
    (_players_not_a_list, "features_malformed_response"),
    (_no_players, "features_malformed_response"),
    (_no_skipped, "features_malformed_response"),
    (_skipped_as_text, "features_malformed_response"),
    (_no_target, "features_malformed_response"),
])
def test_an_answer_that_is_not_the_whole_league_asked_about_is_no_answer(spoil, reason):
    league = _league()
    answer = _answer(league)
    spoil(answer)
    responses.add(responses.POST, FEATURES + PRESEASON_PATH, json=answer, status=200)

    built = _ask(_client(), league)

    # Not one good line of it is kept: a caller stores a league or nothing
    assert built == BuiltPreseason.unavailable(reason) and built.breakdowns == () and built.projections == []


@responses.activate
@pytest.mark.parametrize("sent", ["Infinity", "-Infinity", "NaN", "1e999", "1" + "0" * 400])
def test_a_figure_that_is_not_finite_is_not_stored(sent):
    """Python's reader takes what JSON proper has no word for, and a number no float holds."""
    league = _league()
    text = json.dumps(_answer(league)).replace('"td_rate": ', f'"td_rate": {sent}, "was": ', 1)
    assert sent in text
    responses.add(responses.POST, FEATURES + PRESEASON_PATH, body=text, status=200, content_type="application/json")

    assert _ask(_client(), league) == BuiltPreseason.unavailable("features_malformed_response")


# ---- no answer ------------------------------------------------------------------------------------


@responses.activate
def test_with_nobody_in_the_league_there_is_nothing_to_ask():
    league = _league() | {"roster": set()}

    built = _ask(_client(), league)

    assert built.available and built.breakdowns == () and built.skipped == () and built.version == "test-1"
    assert len(responses.calls) == 0
    # and so it is without the service too: the pipeline's empty day needs no engine
    assert _ask(EngineClient(None, None), league).available


@responses.activate
@pytest.mark.parametrize("status, body, reason", [
    (400, {"error": "two adjustments for player 1641705", "code": "PRESEASON_BAD_REQUEST"}, "features_http_400"),
    (401, {"error": "unauthorized"}, "features_http_401"),
    (503, {"error": "shutting down"}, "features_http_503"),
    (502, "upstream exploded", "features_http_502"),
    (200, ["not", "an", "answer"], "features_malformed_response"),
    (200, "<html>", "features_malformed_response"),
])
def test_a_refusal_or_an_answer_that_does_not_parse_is_unavailable_with_the_reason(status, body, reason):
    kwargs = {"json": body} if not isinstance(body, str) else {"body": body}
    responses.add(responses.POST, FEATURES + PRESEASON_PATH, status=status, **kwargs)

    assert _ask(_client(), _league()) == BuiltPreseason.unavailable(reason)
    assert len(responses.calls) == 1                         # one request: no retry here, the next run asks


@responses.activate
@pytest.mark.parametrize("error, reason", [
    (requests.Timeout("read timed out"), "features_timeout"),
    (requests.ConnectionError("refused"), "features_ConnectionError"),
])
def test_a_service_that_cannot_be_reached_is_unavailable_not_raised(error, reason):
    responses.add(responses.POST, FEATURES + PRESEASON_PATH, body=error)
    assert _ask(_client(), _league()) == BuiltPreseason.unavailable(reason)


@responses.activate
@pytest.mark.parametrize("url, token", [(None, TOKEN), ("", TOKEN), ("  ", TOKEN), (FEATURES, None), (FEATURES, "")])
def test_without_the_service_nothing_is_asked(url, token):
    client = EngineClient(features_url=url, features_token=token)
    assert _ask(client, _league()) == BuiltPreseason.unavailable("features_not_configured")
    assert len(responses.calls) == 0


@responses.activate
def test_a_bug_on_the_way_out_is_a_reason_not_a_traceback():
    class Broken(EngineClient):
        def _post(self, *args, **kwargs):
            raise RuntimeError("no route to anywhere")

    assert _ask(Broken(FEATURES, TOKEN), _league()) == BuiltPreseason.unavailable("features_RuntimeError")
    # nor is a fact this client can't write down: the question is never sent
    league = _league()
    league["history"][WEMBY].append(SimpleNamespace(season=2022))
    assert _ask(_client(), league) == BuiltPreseason.unavailable("features_AttributeError")
    assert len(responses.calls) == 0


@responses.activate
def test_each_question_is_one_log_line_and_the_token_is_in_none():
    lines = []
    client = _client()
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append(("info", e, kw)),
                                  warning=lambda e, **kw: lines.append(("warning", e, kw)))
    league = _league()
    responses.add(responses.POST, FEATURES + PRESEASON_PATH, json=_answer(league) | {"ms": 3.25}, status=200)
    responses.add(responses.POST, FEATURES + PRESEASON_PATH, status=400,
                  json={"error": "the adjustment of player 1641705: no stat is called \"vibes\""})

    _ask(client, league)
    _ask(client, league)

    assert [(level, event) for level, event, _ in lines] == [("info", "engine_preseason"),
                                                             ("warning", "engine_preseason")]
    built, refused = (fields for _, _, fields in lines)
    assert (built["available"], built["target"], built["coefficients"], built["status_code"]) == (
        True, 2026, "test-1", 200)
    assert (built["roster"], built["history"], built["espn"], built["adjustments"]) == (4, 5, 2, 1)
    assert (built["players"], built["skipped"], built["build_ms"], built["reason"]) == (3, 1, 3.25, None)
    assert (refused["available"], refused["reason"], refused["status_code"], refused["players"]) == (
        False, "features_http_400", 400, 0)
    assert "no stat is called" in refused["error"] and refused["build_ms"] is None
    assert TOKEN not in repr(lines)


def test_a_failure_nobody_expected_is_logged_by_its_type_alone():
    """What it says could quote anything it was handed, the header included."""
    class Broken(EngineClient):
        def _post(self, *args, **kwargs):
            raise ValueError(f"Invalid header value b'Bearer {TOKEN}'")

    lines = []
    client = Broken(FEATURES, TOKEN)
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append(kw), warning=lambda e, **kw: lines.append(kw))

    assert _ask(client, _league()) == BuiltPreseason.unavailable("features_ValueError")
    assert [(line["reason"], line["error"]) for line in lines] == [("features_ValueError", None)]
    assert TOKEN not in repr(lines)
