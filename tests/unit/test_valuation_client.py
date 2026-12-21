"""
`services.valuation_client` on the features service ("Facts in Python, processing in Rust",
step 3a): the editor's ranks and the morning's boards are asked of the Rust valuation, with this
platform's facts as the request. Anything the service can't answer (not set up, an error, a
refusal, a timeout, facts that couldn't be read, an answer that doesn't parse) is an unavailable
answer with the reason, never an exception: the editor still has its four lines, and the
pipeline fails its run so the next tick asks again. (Until the plan's step 7 the backend's
Python answered instead.) The features token rides in the header and never in a log line.
"""

import json
from datetime import date
from types import SimpleNamespace

import pytest
import requests
import responses
from pydantic import SecretStr

from services import board_facts
from services.board_facts import DailyFacts
from services.valuation_client import (
    FEATURES_DAILY_PATH,
    FEATURES_STANDARD_PATH,
    Valuation,
    ValuationClient,
    valuation_client_from_settings,
)

pytestmark = pytest.mark.unit

FEATURES = "http://features.railway.internal:8080"
FEATURES_TOKEN = "features-secret-token"
PLAYERS = [{"player_id": 1, "line": {"pts": 30.0}, "games": 70, "team": "SAS", "dd_rate": 0.5, "td_rate": 0.1}]


def _standard_answer():
    return {
        "league_size": 12, "rounds": 13, "playoff_weight": 2.0, "playoff_weeks": [20, 21, 22, 23], "ms": 4.2,
        "players": [{"player_id": 1, "points_rank": 1, "points_value": 30.0, "points_season": 2100.0,
                     "category_rank": 1, "category_value": 31.5, "category_score": 1.3, "games": 70.0}],
    }


class Facts:
    """`board_facts` with the reads replaced."""

    def __init__(self, facts=None, error=None):
        self.facts, self.error, self.asked = facts, error, []

    def read_daily(self, shadow=False):
        self.asked.append(shadow)
        if self.error:
            raise self.error
        return self.facts

    def standard_request(self, players):
        return {"calendar": [], "scoring": board_facts.scoring(), "players": players}


def _facts(**over):
    request = {"season": "2026-27", "today": "2026-12-11", "in_season": True, "calendar": [], "scoring": {},
               "projections": [], "season_rows": [], "current_team": {}, "live": None}
    values = dict(request=request, season="2026-27", in_season=True, season_as_of=date(2026, 12, 10),
                  injuries={2: "OUT"})
    values.update(over)
    return DailyFacts(**values)


def _daily_answer(**over):
    place = {"rank": 1, "value": 50.5, "score": 3100.2, "games": 61.4}
    data = {
        "season": "2026-27", "as_of": "2026-12-11", "in_season": True, "model": "three-part-1",
        "live_as_of": "2026-12-11", "prior_games": 10, "league_size": 12, "rounds": 13, "playoff_weight": 2.0,
        "playoff_weeks": [20, 21, 22, 23], "counts": {"pool": 2, "live": 2, "blended": 1, "season_only": 0},
        "ms": 61.0,
        "players": [
            {"player_id": 1, "line_source": "live", "team": "SAS", "season_gp": 20, "points": place,
             "categories": dict(place, rank=2)},
            {"player_id": 2, "line_source": "live", "team": "SAS", "season_gp": 0,
             "points": dict(place, rank=2), "categories": dict(place, rank=1)},
        ],
    }
    data.update(over)
    return data


def _client(facts=None):
    return ValuationClient(features_url=FEATURES, features_token=FEATURES_TOKEN, facts=facts or Facts(_facts()))


# ---- the editor's ranks ---------------------------------------------------------


@responses.activate
def test_the_editors_ranks_come_from_the_features_service():
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, json=_standard_answer(), status=200)

    valuation = _client().standard(PLAYERS, correlation_id="corr-1")

    assert valuation.available and valuation.ranks[1].points_rank == 1
    assert valuation.playoff_weeks == (20, 21, 22, 23)
    (call,) = responses.calls
    assert call.request.headers["Authorization"] == f"Bearer {FEATURES_TOKEN}"
    assert call.request.headers["X-Correlation-ID"] == "corr-1"
    body = json.loads(call.request.body)
    assert body["players"] == PLAYERS
    assert body["scoring"]["weights"][0] == ["pts", 1.0]


@responses.activate
@pytest.mark.parametrize("status, reason", [(400, "features_http_400"), (401, "features_http_401"),
                                            (500, "features_http_500"), (503, "features_http_503")])
def test_a_refusal_is_unavailable_with_the_status(status, reason):
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, json={"error": "no", "code": "BOARD_BAD_REQUEST"},
                  status=status)

    valuation = _client().standard(PLAYERS)

    assert not valuation.available and valuation.reason == reason and valuation.ranks == {}
    assert len(responses.calls) == 1                     # one request, no retry, nobody else asked


@responses.activate
@pytest.mark.parametrize("error, reason", [
    (requests.Timeout("read timed out"), "features_timeout"),
    (requests.ConnectionError("refused"), "features_ConnectionError"),
])
def test_transport_failures_are_unavailable_not_raised(error, reason):
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, body=error)
    valuation = _client().standard(PLAYERS)
    assert not valuation.available and valuation.reason == reason


@responses.activate
@pytest.mark.parametrize("body", [
    {"players": [{"player_id": 1}]},                                    # a rank missing
    {"league_size": 12, "rounds": 13, "playoff_weight": 2.0},           # no players
    ["not", "an", "answer"],
])
def test_an_answer_that_does_not_parse_is_unavailable(body):
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, json=body, status=200)
    valuation = _client().standard(PLAYERS)
    assert not valuation.available and valuation.reason in ("malformed_response", "features_malformed_response")


@responses.activate
def test_an_empty_pool_asks_nothing():
    valuation = _client().standard([])
    assert valuation.available and valuation.ranks == {} and len(responses.calls) == 0


def test_without_the_service_nothing_is_asked():
    client = ValuationClient(features_url=None, features_token=FEATURES_TOKEN)
    assert not client.enabled
    assert client.standard(PLAYERS) == Valuation.unavailable("features_not_configured")
    boards = client.daily_boards()
    assert (boards.available, boards.reason) == (False, "features_not_configured")


@responses.activate
def test_the_token_never_reaches_a_log_line():
    lines = []
    client = _client()
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append((e, kw)),
                                  warning=lambda e, **kw: lines.append((e, kw)))
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, json=_standard_answer(), status=200)
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, body="upstream exploded", status=502)
    client.standard(PLAYERS)
    client.standard(PLAYERS)

    assert [event for event, _ in lines] == ["features_standard_valuation"] * 2
    assert lines[0][1]["available"] is True and lines[0][1]["service_ms"] == 4.2
    assert lines[1][1]["reason"] == "features_http_502" and lines[1][1]["error"] == "upstream exploded"
    assert FEATURES_TOKEN not in repr(lines)


@responses.activate
@pytest.mark.parametrize("token", [FEATURES_TOKEN + "\n", "features-secret\r\n-token", "features-secret-tok\u2026"],
                         ids=["a line break after it", "one inside it", "a character no header holds"])
def test_a_token_no_header_can_carry_is_not_sent_and_not_quoted(token):
    """The libraries refuse such a header by quoting it whole, token and all, and one of them
    with an error that is not a transport error: it would be in the warning."""
    lines = []
    client = ValuationClient(features_url=FEATURES, features_token=token, facts=Facts(_facts()))
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append((e, kw)),
                                  warning=lambda e, **kw: lines.append((e, kw)))

    assert client.standard(PLAYERS) == Valuation.unavailable("features_token_malformed")
    assert not client.daily_boards().available and client.daily_boards().reason == "features_token_malformed"

    assert len(responses.calls) == 0
    assert "secret" not in repr(lines)


@responses.activate
def test_a_failure_that_quotes_the_token_is_logged_without_it():
    lines = []
    client = _client()
    client._log = SimpleNamespace(info=lambda e, **kw: lines.append((e, kw)),
                                  warning=lambda e, **kw: lines.append((e, kw)))
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, body=f"no such token: Bearer {FEATURES_TOKEN}",
                  status=401)
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH,
                  body=requests.ConnectionError(f"reset while sending Authorization: Bearer {FEATURES_TOKEN}"))

    assert client.standard(PLAYERS).reason == "features_http_401"
    assert client.standard(PLAYERS).reason == "features_ConnectionError"

    assert [fields["error"] for _, fields in lines] == [
        "no such token: Bearer [token]", "reset while sending Authorization: Bearer [token]"]
    assert FEATURES_TOKEN not in repr(lines)


def test_unavailable_carries_no_ranks():
    assert Valuation.unavailable("features_timeout") == Valuation(available=False, reason="features_timeout")


# ---- the morning's boards ---------------------------------------------------------


@responses.activate
def test_the_days_boards_are_valued_on_the_facts_read_here(monkeypatch):
    responses.add(responses.POST, FEATURES + FEATURES_DAILY_PATH, json=_daily_answer(), status=200)
    lines = []
    facts = Facts(_facts())
    client = _client(facts)
    monkeypatch.setattr(client, "_log", SimpleNamespace(info=lambda e, **kw: lines.append((e, kw)),
                                                        warning=lambda e, **kw: lines.append((e, kw))))

    boards = client.daily_boards(correlation_id="corr-9", shadow=True)

    assert facts.asked == [True]
    assert boards.available and boards.in_season and boards.model == "three-part-1"
    assert (boards.as_of, boards.live_as_of, boards.season_as_of) == (
        date(2026, 12, 11), date(2026, 12, 11), date(2026, 12, 10))
    # the injury flags are this platform's, beside each place
    assert [(p.player_id, p.injury_status, p.points.rank) for p in boards.players] == [(1, None, 1), (2, "OUT", 2)]
    (call,) = responses.calls
    assert json.loads(call.request.body)["today"] == "2026-12-11"
    assert call.request.headers["Authorization"] == f"Bearer {FEATURES_TOKEN}"
    (event, fields), = lines
    assert event == "features_daily_boards" and fields["available"] and fields["service_ms"] == 61.0
    assert FEATURES_TOKEN not in repr(lines)


@responses.activate
@pytest.mark.parametrize("facts, reason", [(Facts(None), "no_cv_projection"),
                                           (Facts(error=RuntimeError("db down")), "features_RuntimeError")])
def test_facts_that_cannot_be_read_ask_nothing_and_fail_the_boards(facts, reason):
    boards = _client(facts).daily_boards()

    assert (boards.available, boards.reason) == (False, reason)
    assert len(responses.calls) == 0


@responses.activate
def test_a_refused_request_fails_the_boards():
    responses.add(responses.POST, FEATURES + FEATURES_DAILY_PATH, json={"code": "BOARD_BAD_REQUEST"}, status=400)

    boards = _client().daily_boards(shadow=True)

    assert (boards.available, boards.reason) == (False, "features_http_400") and boards.players == ()
    assert len(responses.calls) == 1


@responses.activate
def test_a_timeout_fails_the_boards_not_the_caller():
    responses.add(responses.POST, FEATURES + FEATURES_DAILY_PATH, body=requests.Timeout("slow"))
    assert _client().daily_boards().reason == "features_timeout"


@responses.activate
def test_a_malformed_answer_is_not_stored():
    responses.add(responses.POST, FEATURES + FEATURES_DAILY_PATH, json={"players": [{"player_id": 1}]}, status=200)

    boards = _client().daily_boards()

    assert not boards.available and boards.reason == "malformed_response"


# ---- settings ---------------------------------------------------------------------


def test_from_settings_reads_the_features_address_and_token():
    settings = SimpleNamespace(features_server_endpoint=FEATURES + "/", features_token=SecretStr(FEATURES_TOKEN))
    client = valuation_client_from_settings(settings)
    assert client.enabled and client._features_url == FEATURES
    # without the token the service is not asked
    settings.features_token = None
    assert not valuation_client_from_settings(settings).enabled


def test_the_features_endpoint_stays_on_the_private_network(monkeypatch):
    from core.settings import Settings

    monkeypatch.setenv("RAILWAY_ENVIRONMENT_NAME", "production")
    monkeypatch.setenv("BACKEND_INTERNAL_URL", "http://backend.railway.internal:8080")
    monkeypatch.setenv("FEATURES_SERVER_ENDPOINT", "https://features.example.com")
    with pytest.raises(ValueError, match="FEATURES_SERVER_ENDPOINT"):
        Settings()
    monkeypatch.setenv("FEATURES_SERVER_ENDPOINT", FEATURES)
    assert Settings().features_server_endpoint == FEATURES
