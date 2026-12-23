"""
This service's contract: the calls whose answers another service or the browser reads by type, as one
OpenAPI 3.1 document written from the routes and models themselves.

So far that is the live push. gofer's clock reads the live-stats answer and hands on the sheet it
carries; the live wire diffs the sheet, and the browser reads what the wire streams. The same answer
names the games whose plays are due, gofer asks for those (live-plays), and what changed goes the same
way. The rest of gofer's calls answer with nothing it reads by name.

The type registry (court-vision/typestry) keeps the document and generates the types the other side
uses from it, so nothing here is typed again elsewhere. `scripts/export_contract.py` prints it and CI
publishes it (.github/workflows/contract.yml). The dashboard's API is a separate document
(scripts/export_openapi.py).
"""

from typing import Any

from fastapi import FastAPI

from api.v1 import live_plays, pipelines
from schemas.live_plays import LivePlaysResponse
from schemas.live_stats import LiveStatsResponse


def contract() -> dict[str, Any]:
    app = FastAPI(
        title="Court Vision data platform",
        version="1",
        description="What the data platform answers the services that call it, and what the live wire sends the browser.",
        # An operation is named after its function: the reader's names come from it (trigger_live_stats).
        generate_unique_id_function=lambda route: route.name,
        # One name is one type, whichever way it travels.
        separate_input_output_schemas=False,
    )
    app.add_api_route("/v1/internal/pipelines/live-stats", pipelines.trigger_live_stats, methods=["POST"],
                      response_model=LiveStatsResponse)
    app.add_api_route("/v1/internal/live-plays", live_plays.read_live_plays, methods=["POST"],
                      response_model=LivePlaysResponse)
    return app.openapi()
