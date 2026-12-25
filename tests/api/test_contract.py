"""
This service's contract (api/contract.py) says what it really does: each of its paths is a route main.py
serves, answering with the same model. The type registry checks what a change to it would break
(.github/workflows/contract.yml).
"""

import pytest
from fastapi.routing import iter_route_contexts

from api.contract import contract


@pytest.fixture(scope="module")
def doc() -> dict:
    return contract()


@pytest.mark.api
def test_its_paths_are_routes_served_with_the_same_answer(doc):
    from main import app

    served = {(r.path, method): r for r in iter_route_contexts(app.routes) for method in (r.methods or ())}
    assert doc["paths"]
    for path, ops in doc["paths"].items():
        for method, op in ops.items():
            good, = (said for status, said in op["responses"].items() if status.startswith("2"))
            answer = good["content"]["application/json"]["schema"]["$ref"].rsplit("/", 1)[-1]
            assert served[path, method.upper()].response_model.__name__ == answer
            assert served[path, method.upper()].endpoint.__name__ == op["operationId"]


@pytest.mark.api
def test_ids_stay_named(doc):
    """What the registry builds distinct types from: an id inlined as a plain integer would be one anywhere."""
    schemas = doc["components"]["schemas"]
    line, game = schemas["LiveSheetLine"]["properties"], schemas["LiveSheetGame"]["properties"]
    assert line["player_id"]["$ref"].endswith("/NbaPlayerId")
    assert {"$ref": "#/components/schemas/EspnPlayerId"} in line["espn_id"]["anyOf"]
    assert line["game_id"] == game["game_id"] == {"$ref": "#/components/schemas/NbaGameId"}


@pytest.mark.api
def test_the_sheets_fields_are_always_there(doc):
    """The live wire passes a line on through its own build's type, so what a line has is never left out."""
    for name in ("LiveSheet", "LiveSheetGame", "LiveSheetLine"):
        message = doc["components"]["schemas"][name]
        assert set(message["required"]) == set(message["properties"])


@pytest.mark.api
def test_a_look_answers_what_the_flows_service_goes_by(doc):
    """What the flows' objects read of an answer is always in it, but for the times, the memory and the changes a
    look may have nothing to say about."""
    answer = doc["components"]["schemas"]["LookAnswer"]
    assert set(answer["required"]) == {"did", "timed"}
    assert set(answer["properties"]) == {"did", "due_at", "reprice", "timed", "night", "mark", "late_scratches", "heard"}
    steps = {path for path in doc["paths"] if path.startswith("/v1/internal/flows/")}
    assert steps == {f"/v1/internal/flows/{step}" for step in
                     ("nights/{night}/look", "mornings/{day}/look", "calendar/{job}/look", "sources/{source}/look",
                      "leagues/{league}/look", "news-reader/look", "timers")}


@pytest.mark.api
def test_the_commands_are_its_webhooks(doc):
    """What the clock and this service tell the flows service's objects, by the name Restate addresses."""
    takes = {name: hook["post"]["requestBody"]["content"]["application/json"]["schema"]["$ref"].rsplit("/", 1)[-1]
             for name, hook in doc["webhooks"].items()}
    assert takes == {"Night/state": "NightState", "Source/tick": "Tick", "Engine/poke": "Poke"}


@pytest.mark.api
def test_a_live_stats_answer_carries_the_state_the_clock_sends_on(doc):
    schemas = doc["components"]["schemas"]
    assert {"$ref": "#/components/schemas/NightState"} in schemas["LiveStatsData"]["properties"]["night"]["anyOf"]


@pytest.mark.api
def test_a_job_report_leaves_out_only_what_a_run_may_not_have(doc):
    """gofer sends the type made from this, so a field that may be missing here is a pointer there."""
    report = doc["components"]["schemas"]["JobReport"]
    assert set(report["properties"]) - set(report["required"]) == {"http_status", "error_message", "response_snippet"}
    assert doc["components"]["schemas"]["JobResult"]["enum"] == ["success", "failure"]
