"""
`services.valuation_client` on the features service ("Facts in Python, processing in Rust",
step 3a): the editor's ranks and the morning's boards are asked of the Rust valuation first, with
this platform's facts as the request, and the backend's Python answers only when the service
can't (not set up, an error, a refusal, facts that couldn't be read). The features token rides in
the header and never in a log line.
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
    DAILY_RANKINGS_PATH,
    FEATURES_DAILY_PATH,
    FEATURES_STANDARD_PATH,
    VALUATION_PATH,
    ValuationClient,
    valuation_client_from_settings,
)

pytestmark = pytest.mark.unit

BASE = "http://api.railway.internal:8080"
FEATURES = "http://features.railway.internal:8080"
TOKEN = "pipeline-secret-token"
FEATURES_TOKEN = "features-secret-token"
PLAYERS = [{"player_id": 1, "line": {"pts": 30.0}, "games": 70, "team": "SAS", "dd_rate": 0.5, "td_rate": 0.1}]


def _standard_answer():
    return {
        "league_size": 12, "rounds": 13, "playoff_weight": 2.0, "playoff_weeks": [20, 21, 22, 23], "ms": 4.2,
        "players": [{"player_id": 1, "points_rank": 1, "points_value": 30.0, "points_season": 2100.0,
                     "category_rank": 1, "category_value": 31.5, "category_score": 1.3, "games": 70.0}],
    }


def _backend_standard():
    data = dict(_standard_answer(), players=[dict(_standard_answer()["players"][0], points_rank=7)])
    return {"status": "success", "message": "ok", "data": data}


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


def _client(facts=None, base=BASE):
    return ValuationClient(base, TOKEN, features_url=FEATURES, features_token=FEATURES_TOKEN,
                           facts=facts or Facts(_facts()))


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
@pytest.mark.parametrize("status", [400, 503])
def test_the_backend_answers_when_the_service_cannot(status):
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, json={"error": "no", "code": "BOARD_BAD_REQUEST"},
                  status=status)
    responses.add(responses.POST, BASE + VALUATION_PATH, json=_backend_standard(), status=200)

    valuation = _client().standard(PLAYERS)

    assert valuation.available and valuation.ranks[1].points_rank == 7
    assert [c.request.url for c in responses.calls] == [FEATURES + FEATURES_STANDARD_PATH, BASE + VALUATION_PATH]
    assert responses.calls[1].request.headers["Authorization"] == f"Bearer {TOKEN}"


@responses.activate
def test_a_timeout_on_the_service_goes_to_the_backend():
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, body=requests.Timeout("slow"))
    responses.add(responses.POST, BASE + VALUATION_PATH, json=_backend_standard(), status=200)

    assert _client().standard(PLAYERS).ranks[1].points_rank == 7


@responses.activate
def test_without_a_backend_the_services_failure_is_the_answer():
    responses.add(responses.POST, FEATURES + FEATURES_STANDARD_PATH, json={}, status=500)

    valuation = _client(base=None).standard(PLAYERS)

    assert not valuation.available and valuation.reason == "features_http_500"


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
@pytest.mark.parametrize("facts", [Facts(None), Facts(error=RuntimeError("db down"))])
def test_the_backend_builds_the_boards_when_the_facts_cannot_be_read(facts):
    backend = {"status": "success", "message": "ok", "data": dict(_daily_answer(), model="season-blend-1")}
    responses.add(responses.POST, BASE + DAILY_RANKINGS_PATH, json=backend, status=200)

    boards = _client(facts).daily_boards()

    assert boards.available and boards.model == "season-blend-1"
    assert [c.request.url for c in responses.calls] == [BASE + DAILY_RANKINGS_PATH]


@responses.activate
def test_the_backend_builds_the_boards_when_the_service_refuses():
    responses.add(responses.POST, FEATURES + FEATURES_DAILY_PATH, json={"code": "BOARD_BAD_REQUEST"}, status=400)
    backend = {"status": "success", "message": "ok", "data": dict(_daily_answer(), model="season-blend-1")}
    responses.add(responses.POST, BASE + DAILY_RANKINGS_PATH + "?shadow=true", json=backend, status=200)

    boards = _client().daily_boards(shadow=True)

    assert boards.available and boards.model == "season-blend-1"


@responses.activate
def test_a_malformed_answer_is_not_stored():
    responses.add(responses.POST, FEATURES + FEATURES_DAILY_PATH, json={"players": [{"player_id": 1}]}, status=200)

    boards = _client(base=None).daily_boards()

    assert not boards.available and boards.reason == "malformed_response"


# ---- settings ---------------------------------------------------------------------


def test_from_settings_asks_the_features_service_first():
    settings = SimpleNamespace(backend_internal_url=BASE, pipeline_api_token=SecretStr(TOKEN),
                               features_server_endpoint=FEATURES + "/", features_token=SecretStr(FEATURES_TOKEN))
    client = valuation_client_from_settings(settings)
    assert client.features_enabled and client._features_url == FEATURES
    # without the token the service is not asked
    settings.features_token = None
    assert not valuation_client_from_settings(settings).features_enabled


def test_the_features_endpoint_stays_on_the_private_network(monkeypatch):
    from core.settings import Settings

    monkeypatch.setenv("RAILWAY_ENVIRONMENT_NAME", "production")
    monkeypatch.setenv("BACKEND_INTERNAL_URL", "http://backend.railway.internal:8080")
    monkeypatch.setenv("FEATURES_SERVER_ENDPOINT", "https://features.example.com")
    with pytest.raises(ValueError, match="FEATURES_SERVER_ENDPOINT"):
        Settings()
    monkeypatch.setenv("FEATURES_SERVER_ENDPOINT", FEATURES)
    assert Settings().features_server_endpoint == FEATURES
