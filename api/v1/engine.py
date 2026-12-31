"""
The pricing engine, as the dashboard reaches it.

    POST /v1/internal/engine/reprice      price the league again: the Model page's "Reprice now"

The engine prices again by itself whenever a flow or gofer's clock says something it reads has moved. This
is for the change neither of them sees, one made by hand in the database.
"""

from fastapi import APIRouter, HTTPException, Security

from cv_core.pipeline_auth import verify_pipeline_token
from schemas.common import ApiStatus, BaseResponse
from services.clients import flows_client

router = APIRouter(prefix="/engine", tags=["engine"])


@router.post("/reprice", response_model=BaseResponse)
async def reprice(_: str = Security(verify_pipeline_token)) -> BaseResponse:
    """Have the pricing engine read its tables again. The answer says it was asked, not that it is done:
    it prices within a few seconds."""
    if not flows_client.configured():
        raise HTTPException(status_code=503, detail="RESTATE_INGRESS_URL is not set, so the engine can't be asked.")
    if not await flows_client.poke_engine("asked from the dashboard"):
        raise HTTPException(status_code=502, detail="The scheduler (Restate) didn't take it. Try again in a minute.")
    return BaseResponse(status=ApiStatus.SUCCESS, message="The engine was asked to price again")
