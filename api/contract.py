"""
This service's contract: the calls whose answers another service or the browser reads by type, and the
messages the durable flows are sent, as one OpenAPI 3.1 document written from the routes and models
themselves.

    paths       the live push: gofer's clock reads the live-stats answer and hands on the sheet it
                carries, the live wire diffs the sheet, and the browser reads what the wire streams.
                The same answer names the games whose plays are due, gofer asks for those (live-plays),
                and what changed goes the same way;
                the steps of the durable flows that run game nights; what follows a reprice; and the
                report gofer sends of each run of a job
    webhooks    what an object of the flows service is told from outside, named {object}/{handler} as
                Restate addresses them

The rest of gofer's calls answer with nothing it reads by name.

The type registry (court-vision/typestry) keeps the document and generates the types the other side
uses from it, so nothing here is typed again elsewhere. `scripts/export_contract.py` prints it and CI
publishes it (.github/workflows/contract.yml). The dashboard's API is a separate document
(scripts/export_openapi.py).
"""

from typing import Any

from fastapi import FastAPI

from api.v1 import cron, flows, live_plays, night_prices, pipelines
from cv_core.flows import Command
from schemas.cron import JobReportKept
from schemas.flows import COMMANDS
from schemas.live_plays import LivePlaysResponse
from schemas.live_stats import LiveStatsResponse
from schemas.model_scores import NightPricesResponse


def _send(app: FastAPI, command: Command) -> None:
    async def sent(message: command.takes): ...   # type: ignore[valid-type]

    app.webhooks.add_api_route(f"{command.object}/{command.handler}", sent, methods=["POST"],
                               operation_id=f"{command.object}_{command.handler}".lower(),
                               summary=f"{command.object}.{command.handler}", description=command.says,
                               response_model=command.answers)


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
    app.include_router(flows.router, prefix="/v1/internal")
    app.add_api_route("/v1/internal/night-prices", night_prices.keep_night_prices, methods=["POST"],
                      response_model=NightPricesResponse)
    app.add_api_route("/v1/internal/cron/job-runs", cron.ingest_cron_run, methods=["POST"],
                      response_model=JobReportKept, status_code=201)
    for command in COMMANDS:
        _send(app, command)
    return app.openapi()
