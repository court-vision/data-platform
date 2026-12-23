"""
A pipeline run from a route is one no flow made: when it wrote what the pricing engine reads, the route
pokes the engine itself (services/flows_client.py), once, and not for a run that another one's lock kept out.
"""

import asyncio
import os
import time

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import pipelines as pipelines_api
from api.v1 import projections as projections_api
from db.models.nba import ProjectionAdjustment
from pipelines import PIPELINE_REGISTRY
from schemas.common import ApiStatus
from schemas.pipeline import PipelineResult

pytestmark = pytest.mark.api

BASE = "/v1/internal/pipelines"


@pytest.fixture
def by_hand(monkeypatch):
    class ByHand:
        ends, pokes, ran = ApiStatus.SUCCESS, [], []

        def post(self, path):
            """The call, and what it left running behind its answer."""
            res = client.post(BASE + path, headers={"Authorization": f"Bearer {os.environ['PIPELINE_API_TOKEN']}"})
            assert res.status_code == 200, res.text
            until = time.monotonic() + 5
            while pipelines_api._POSTSEASON_RUNS and time.monotonic() < until:
                time.sleep(0.01)

    state = ByHand()
    state.pokes, state.ran = [], []

    async def run_pipeline(name, **kwargs):
        state.ran.append(name)
        return PipelineResult(status=state.ends, message=name, started_at="")

    async def run_all(**kwargs):
        return {name: await run_pipeline(name) for name in ("player_game_stats", "team_stats")}

    async def poke(why):
        state.pokes.append(why)
        return True

    monkeypatch.setattr(pipelines_api, "run_pipeline", run_pipeline)
    monkeypatch.setattr(pipelines_api, "run_all_pipelines", run_all)
    monkeypatch.setattr(pipelines_api, "poke_engine", poke)
    monkeypatch.setattr(pipelines_api, "_last_regular_night", lambda: None)
    monkeypatch.setattr(pipelines_api.bus, "emit_due", lambda *a: True)
    app = FastAPI()
    app.include_router(pipelines_api.router, prefix="/v1/internal")
    with TestClient(app) as client:
        yield state


@pytest.mark.parametrize("path", [
    "/daily-player-stats", "/cumulative-player-stats", "/game-schedule", "/game-start-times", "/player-profiles",
    "/game-history", "/preseason-market", "/cv-projection", "/live-projection", "/daily-rankings?force=true",
    "/analyst?wait=true", "/analyst", "/playoffs", "/all/sync",
])
def test_a_run_that_wrote_what_the_engine_reads_pokes_it_once(by_hand, path):
    by_hand.post(path)
    assert by_hand.ran and len(by_hand.pokes) == 1
    by_hand.pokes.clear()
    by_hand.ends = ApiStatus.ERROR            # it may have written part of it
    by_hand.post(path)
    assert len(by_hand.pokes) == 1
    by_hand.pokes.clear()
    by_hand.ends = ApiStatus.SKIPPED          # somebody else's run is going
    by_hand.post(path)
    assert by_hand.pokes == []


@pytest.mark.parametrize("path", ["/player-ownership", "/team-stats", "/move-ledger", "/model-score"])
def test_a_run_the_engine_reads_nothing_of_doesnt(by_hand, path):
    by_hand.post(path)
    assert by_hand.ran and by_hand.pokes == []


def test_the_run_of_everything_pokes_it_at_the_end(by_hand, monkeypatch):
    monkeypatch.setattr(pipelines_api, "_check_unmet_dependencies", lambda *a: [])
    by_hand.post("/all")

    async def ended():
        while len(by_hand.ran) < len(PIPELINE_REGISTRY) and not by_hand.pokes:
            await asyncio.sleep(0.01)

    asyncio.run(asyncio.wait_for(ended(), 10))
    assert by_hand.pokes == ["every pipeline was run"]


@pytest.mark.parametrize(("call", "said"), [
    (lambda: projections_api.retire_adjustment(7), "an adjustment was changed"),
    (lambda: projections_api.retire_note(7), "a season note was changed"),
])
def test_a_change_to_a_note_pokes_it_even_when_the_projection_wasnt_built(monkeypatch, call, said):
    pokes = []

    async def run_pipeline(name, **kwargs):
        return PipelineResult(status=ApiStatus.ERROR, message="no", started_at="")

    async def poke(why):
        pokes.append(why)

    monkeypatch.setattr(projections_api, "run_pipeline", run_pipeline)
    monkeypatch.setattr(projections_api, "poke_engine", poke)
    monkeypatch.setattr(ProjectionAdjustment, "retire", classmethod(lambda cls, *a: True))
    asyncio.run(call())
    assert pokes == [said]
