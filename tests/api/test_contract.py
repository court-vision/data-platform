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
            answer = op["responses"]["200"]["content"]["application/json"]["schema"]["$ref"].rsplit("/", 1)[-1]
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
