"""
`services.clients.analyst_client`: the analyst pipeline's one call per read and the
month's spend. A 200 envelope reads into how the read went; anything else (no
base URL, a refused token, a provider failure, a timeout, an answer the contract
doesn't have) is `unavailable` with the reason, never an exception.
"""

import json

import pytest
import requests
import responses

from services.clients.analyst_client import UNAVAILABLE, AnalystClient, Month, ReadResult, analyst_client_from_settings
from tests.backend_fakes import envelope, proposal, read

pytestmark = pytest.mark.unit

BASE = "http://api.railway.internal:8080"
READ_PATH = "/v1/internal/jobs/analyst/read"
SPEND_PATH = "/v1/internal/jobs/analyst/spend"
TOKEN = "pipeline-secret-token"
BODY = {"season": "2026-27", "as_of": "2026-11-16", "player_id": 7, "name": "Luka Dončić", "items": []}
PROPOSAL = proposal(decision="write", return_date="2026-12-08", cites=["news:91"])


@responses.activate
def test_a_read_comes_back_as_its_proposal_and_what_it_cost():
    responses.add(responses.POST, BASE + READ_PATH, json=envelope(read(proposal=PROPOSAL)), status=200)

    result = AnalystClient(BASE, TOKEN).read(BODY, correlation_id="corr-1")

    assert result.outcome == "read" and result.proposal == PROPOSAL
    assert (result.model, result.prompt_version) == ("claude-opus-5-5", "analyst-1")
    # Every token the call read, cached or not
    assert (result.input_tokens, result.output_tokens, result.cost_micros) == (3000, 500, 18200)
    (call,) = responses.calls
    assert call.request.headers["Authorization"] == f"Bearer {TOKEN}"
    assert call.request.headers["X-Correlation-ID"] == "corr-1"
    assert json.loads(call.request.body) == BODY


@responses.activate
@pytest.mark.parametrize("outcome", ["declined", "malformed", "budget", "off"])
def test_every_business_outcome_is_an_answer(outcome):
    responses.add(responses.POST, BASE + READ_PATH, status=200,
                  json=envelope(read(outcome, detail="the answer was cut off" if outcome == "malformed" else None)))

    result = AnalystClient(BASE, TOKEN).read(BODY)

    assert result.outcome == outcome and result.proposal is None
    assert result.cost_micros == (0 if outcome in ("budget", "off") else 18200)


def test_no_base_url_is_unavailable_without_a_request():
    client = AnalystClient(None, TOKEN)
    assert not client.enabled
    assert client.read(BODY) == ReadResult.unavailable("backend_not_configured")
    assert client.month() == Month.unavailable("backend_not_configured")


@responses.activate
@pytest.mark.parametrize("status, reason", [(401, "unauthorized"), (503, "http_503"), (422, "http_422")])
def test_a_failure_is_unavailable_with_its_reason(status, reason):
    responses.add(responses.POST, BASE + READ_PATH, json={"status": "error"}, status=status)
    result = AnalystClient(BASE, TOKEN).read(BODY)
    assert (result.outcome, result.detail) == (UNAVAILABLE, reason)


@responses.activate
def test_a_timeout_and_a_dropped_connection_are_unavailable():
    responses.add(responses.POST, BASE + READ_PATH, body=requests.Timeout("read timed out"))
    assert AnalystClient(BASE, TOKEN).read(BODY).detail == "timeout"
    responses.replace(responses.POST, BASE + READ_PATH, body=requests.ConnectionError("refused"))
    assert AnalystClient(BASE, TOKEN).read(BODY).detail == "ConnectionError"


@responses.activate
@pytest.mark.parametrize("payload", [
    envelope(None),
    envelope(read("guessed")),
    envelope(read(proposal=None)),
    envelope(read(proposal={**PROPOSAL, "decision": "promote"})),
    envelope(read(proposal={k: v for k, v in PROPOSAL.items() if k != "return_date"})),
    ["not", "an", "envelope"],
], ids=["no data", "an outcome nobody knows", "a read with no proposal", "a decision nobody knows",
        "a proposal without a field", "no envelope"])
def test_an_answer_the_contract_does_not_have_is_unavailable(payload):
    responses.add(responses.POST, BASE + READ_PATH, json=payload, status=200)
    result = AnalystClient(BASE, TOKEN).read(BODY)
    assert (result.outcome, result.detail) == (UNAVAILABLE, "malformed_response")


@responses.activate
def test_the_month_is_what_the_reads_have_spent_and_may():
    responses.add(responses.GET, BASE + SPEND_PATH, status=200, json=envelope({
        "enabled": True, "month_spent_micros": 39_800_000, "month_cap_micros": 40_000_000,
        "read_max_micros": 300_000, "model": "claude-opus-5-5", "prompt_version": "analyst-1"}))

    month = AnalystClient(BASE, TOKEN).month(correlation_id="corr-2")

    assert month.available and month.enabled and month.reason is None
    assert (month.spent_micros, month.cap_micros, month.read_max_micros) == (39_800_000, 40_000_000, 300_000)
    # 0.20 left is not one more read's 0.30
    assert month.room is False
    assert Month(available=True, enabled=True, spent_micros=0, cap_micros=40_000_000, read_max_micros=300_000).room
    assert responses.calls[0].request.headers["X-Correlation-ID"] == "corr-2"


@responses.activate
@pytest.mark.parametrize("status, payload, reason", [
    (401, {}, "unauthorized"), (500, {}, "http_500"), (200, {"data": {"spent": 1}}, "malformed_response"),
])
def test_a_month_that_cannot_be_read_says_why(status, payload, reason):
    responses.add(responses.GET, BASE + SPEND_PATH, json=payload, status=status)
    month = AnalystClient(BASE, TOKEN).month()
    assert (month.available, month.reason, month.room) == (False, reason, False)


def test_the_client_is_built_from_the_backends_url_and_the_shared_token():
    class Secret:
        def get_secret_value(self):
            return TOKEN

    settings = type("S", (), {"backend_internal_url": BASE + "/", "pipeline_api_token": Secret()})()
    assert analyst_client_from_settings(settings).enabled
