"""
Projections Editor

The API behind the dashboard's /projections page: Court Vision's projection
with the lines it was built from, and the curated adjustments on top of it.
Everything takes the dashboard's sign-in (core/dashboard_auth.py).

Routes:
    GET    /v1/dashboard/projections                          — every projected player, four lines and ranks
    POST   /v1/dashboard/projections/preview                  — one player's line and ranks under an edit
    PUT    /v1/dashboard/projections/{player_id}/adjustment   — save a new version, then republish
    DELETE /v1/dashboard/projections/{player_id}/adjustment   — retire the live one, then republish
    GET    /v1/dashboard/projections/{player_id}/adjustments  — every version, newest first

    POST   /v1/dashboard/projections/note/preview             — one player's live line under a season note
    PUT    /v1/dashboard/projections/{player_id}/note         — save a season note, then rebuild the live projection
    DELETE /v1/dashboard/projections/{player_id}/note         — retire it, then rebuild
    GET    /v1/dashboard/projections/{player_id}/news         — his recent stored news: what a note can cite

    GET    /v1/dashboard/projections/analyst                  — the analyst's morning digest

The lines of the page and of an adjustment's preview are worked out by the
pricing engine (step 6b of "Facts in Python, processing in Rust") from the
inputs read here. When it can't be asked both answer 503: there is no other
model to work them out with.

A save writes one row to nba.projection_adjustments (append-only: it
supersedes the live row of its scope). A preseason adjustment then runs
cv-projection, so the snapshot the draft board reads is the one the page
showed in its preview. A season note (the Live rankings plan, step 3) leaves
the preseason projection alone and rebuilds the day's live projection, which
is what the board is priced on in season.

The analyst (the Live rankings plan, steps 4 and 5) writes notes of its own,
in a scope of its own. Live (`settings.analyst_live`), the day's projection
reads them under the notes written here; in shadow they reach only a second
projection and second boards. Its digest is read here; nothing on this page
writes for it.
"""

from __future__ import annotations

import asyncio
from datetime import date
from typing import Optional

from fastapi import APIRouter, HTTPException, Path, Query, Security
from typestry import features

from cv_core.logging import get_correlation_id, get_logger
from core.dashboard_auth import signed_in
from core.settings import settings
from datetime import datetime

from db.base import run_in_db_thread
from cv_core.db.models.nba import ProjectionAdjustment
from cv_core.db.models.nba.projection_adjustments import SCOPE_SEASON
from pipelines import run_pipeline
from schemas.analyst import AnalystDigestResponse
from schemas.common import ApiStatus
from schemas.projections import (
    AdjustmentHistory,
    AdjustmentHistoryResponse,
    AdjustmentSave,
    AdjustmentSaved,
    AdjustmentSavedResponse,
    NotePreviewRequest,
    NotePreviewResponse,
    NoteSave,
    NoteSaved,
    NoteSavedResponse,
    PlayerNews,
    PlayerNewsResponse,
    PreviewRequest,
    PreviewResponse,
    ProjectionsResponse,
)
from services.pages import analyst_digest
from services.pages import projection_editor as editor
from services.facts import projection_notes as notes
from services.clients.analyst_client import analyst_client_from_settings
from services.clients.engine_client import TriedNote, engine_client_from_settings
from services.clients.flows_client import engine_told
from services.clients.valuation_client import Valuation, valuation_client_from_settings

router = APIRouter(
    prefix="/dashboard/projections",
    tags=["projections"],
    dependencies=[Security(signed_in)],
)
log = get_logger("projections_api")

_PLAYER_ID = Path(..., ge=1, description="NBA player id (nba.players.id)")


def _valuation(players: list[features.StandardIn]) -> Valuation:
    """Ask the features service to rank a pool. Blocking: call it off the event loop."""
    return valuation_client_from_settings(settings).standard(players)


def _lines(inputs, override=None, correlation_id: Optional[str] = None):
    """Ask the pricing engine for every projected player's lines, with one player's adjustment
    tried in place of his live one when `override` names it. Blocking: call it off the event
    loop. Raises `editor.ProjectionUnavailable` when the engine can't answer."""
    return editor.breakdowns(
        inputs, override, engine=engine_client_from_settings(settings), correlation_id=correlation_id,
    )


def _projection_away(away: editor.ProjectionUnavailable) -> HTTPException:
    return HTTPException(
        status_code=503,
        detail=f"The projection can't be worked out right now: the pricing engine did not answer ({away.reason}). "
               "Try again in a minute",
    )


@router.get("", response_model=ProjectionsResponse)
async def get_projections() -> ProjectionsResponse:
    """
    Every projected player with the four lines side by side — statistical,
    ESPN, blend, final — his live adjustment, and where the final line ranks in
    the standard league next to ESPN's own ranks.

    The pricing engine works the lines out from the same inputs cv-projection
    reads, so the page reflects an adjustment the moment it is saved;
    `unpublished` says how many of them the published snapshot has not caught
    up with. When the engine can't be asked the answer is 503.
    """
    state = await run_in_db_thread(editor.load_state, settings.nba_season, engine_client_from_settings(settings))
    correlation_id = get_correlation_id()

    def build():
        lines = _lines(state.inputs, correlation_id=correlation_id)
        valuation = _valuation(editor.valuation_players(lines, state.inputs.current))
        return editor.build_view(state, lines, valuation)

    try:
        data = await asyncio.to_thread(build)
    except editor.ProjectionUnavailable as away:
        raise _projection_away(away) from None
    adjusted = sum(1 for row in data.players if row.adjustment is not None)
    return ProjectionsResponse(
        status="success",
        message=f"{len(data.players)} players, {adjusted} adjusted",
        data=data,
    )


@router.post("/preview", response_model=PreviewResponse)
async def preview_adjustment(req: PreviewRequest) -> PreviewResponse:
    """
    One player's final line and standard ranks as they stand, and as they
    would be under the adjustment in the body (or with none at all). Nothing is
    written. The whole pool is re-valued, because a rank is a place among
    everybody.

    The pricing engine works both lines out. When it can't be asked the
    answer is 503: there is no other model to try an adjustment on.
    """
    state = await run_in_db_thread(editor.load_state, settings.nba_season, engine_client_from_settings(settings))
    correlation_id = get_correlation_id()

    def build():
        inputs = state.inputs
        before = _lines(inputs, correlation_id=correlation_id)
        change = editor.resolve_change(inputs, req.player_id, req.adjustment)
        after = _lines(inputs, override=(req.player_id, change), correlation_id=correlation_id)
        before_valuation = _valuation(editor.valuation_players(before, inputs.current))
        after_valuation = _valuation(editor.valuation_players(after, inputs.current))
        return editor.build_preview(req.player_id, before, before_valuation, after, after_valuation)

    try:
        preview = await asyncio.to_thread(build)
    except editor.ProjectionUnavailable as away:
        raise _projection_away(away) from None
    if preview is None:
        raise HTTPException(status_code=404, detail=f"Player {req.player_id} is not a projected player")
    return PreviewResponse(status="success", message="Preview computed; nothing was saved", data=preview)


async def _republish(player_id: int) -> AdjustmentSaved:
    """Run cv-projection after a write, so the board reads what was just saved.

    A failed republish does not undo the write: the adjustment is recorded, the
    page says the snapshot is behind, and the next run (or the Republish
    button) catches it up.
    """
    async with engine_told("an adjustment was changed"):     # it reads the adjustments too, whatever the run does
        result = await run_pipeline("cv_projection", options={"force": True})
    published = result.status in (ApiStatus.SUCCESS, ApiStatus.SUCCESS.value)
    if not published:
        log.warning("projection_republish_failed", player_id=player_id, message=result.message, error=result.error)
    return AdjustmentSaved(player_id=player_id, published=published, pipeline=result)


@router.put("/{player_id}/adjustment", response_model=AdjustmentSavedResponse)
async def save_adjustment(body: AdjustmentSave, player_id: int = _PLAYER_ID) -> AdjustmentSavedResponse:
    """
    Make the body the player's live adjustment for the season. The previous
    version is kept and marked superseded. Then republish the projection.
    """
    season = settings.nba_season

    def write() -> Optional[ProjectionAdjustment]:
        if not editor.player_exists(player_id):
            return None
        return ProjectionAdjustment.record(
            player_id, season,
            kind=body.kind, minutes=body.minutes, games=body.games, return_date=body.return_date,
            usage=body.usage, rates=body.rates, note=body.note, source_url=body.source_url,
            author=body.author,
        )

    record = await run_in_db_thread(write)
    if record is None:
        raise HTTPException(status_code=404, detail=f"No player {player_id}")
    log.info("projection_adjustment_saved", player_id=player_id, adjustment_id=record.id,
             kind=body.kind, author=body.author)

    saved = await _republish(player_id)
    saved.adjustment = editor.adjustment_entry(record)
    return AdjustmentSavedResponse(
        status="success",
        message="Adjustment saved and the projection republished" if saved.published
        else "Adjustment saved; the projection was not republished",
        data=saved,
    )


@router.delete("/{player_id}/adjustment", response_model=AdjustmentSavedResponse)
async def retire_adjustment(player_id: int = _PLAYER_ID) -> AdjustmentSavedResponse:
    """
    Withdraw the player's live adjustment without a replacement (the row is
    kept, marked retired), then republish the projection.
    """
    season = settings.nba_season
    retired = await run_in_db_thread(ProjectionAdjustment.retire, player_id, season)
    if not retired:
        raise HTTPException(status_code=404, detail=f"Player {player_id} has no live adjustment for {season}")
    log.info("projection_adjustment_retired", player_id=player_id)

    saved = await _republish(player_id)
    return AdjustmentSavedResponse(
        status="success",
        message="Adjustment retired and the projection republished" if saved.published
        else "Adjustment retired; the projection was not republished",
        data=saved,
    )


@router.get("/{player_id}/adjustments", response_model=AdjustmentHistoryResponse)
async def get_adjustment_history(player_id: int = _PLAYER_ID) -> AdjustmentHistoryResponse:
    """Every version of the player's adjustment this season, newest first:
    the live one, the ones it superseded, and any that were retired."""
    season = settings.nba_season
    versions = await run_in_db_thread(editor.adjustment_history, player_id, season, engine_client_from_settings(settings))
    return AdjustmentHistoryResponse(
        status="success",
        message=f"{len(versions)} version(s)",
        data=AdjustmentHistory(player_id=player_id, season=season, versions=versions),
    )


# ---- notes in season -----------------------------------------------------------------------


def _eastern_now() -> datetime:
    """Now, as Eastern wall-clock time: when a note saved this moment was written."""
    return notes.eastern(datetime.utcnow())


def _tried(season: str, today: date, player_id: int, note: Optional[features.TriedNote],
           correlation_id: Optional[str]) -> TriedNote:
    """Ask the pricing engine about one player under a note. "As he stands" reads the notes
    written here, and under them the analyst's once it is live, so it is what the board
    shows; the note tried replaces whichever of the two he has, as a saved one would.
    Blocking: call it off the event loop."""
    return engine_client_from_settings(settings).tried(
        season, today, player_id, note, analyst_notes=bool(settings.analyst_live), correlation_id=correlation_id,
    )


@router.post("/note/preview", response_model=NotePreviewResponse)
async def preview_note(req: NotePreviewRequest) -> NotePreviewResponse:
    """
    One player's live projection this morning as it stands, and as it would be
    under the season note in the body (or with none at all): the line in a
    game he plays, the games he is expected to play from here, and the
    stretches of the calendar the two are averaged over. Nothing is written.

    The pricing engine works both out from what is stored now. When it can't
    be asked the answer is 503: there is no other model to price a note with.

    It prices the line, not a rank: the board's rank is worked out by the
    backend on its next read, under its own league.
    """
    season = settings.nba_season
    today = notes.today_et()
    note = notes.tried_note(req.note, _eastern_now(), req.review_date, today) if req.note is not None else None
    tried = await asyncio.to_thread(_tried, season, today, req.player_id, note, get_correlation_id())
    if not tried.available:
        raise HTTPException(
            status_code=503,
            detail=f"The preview can't be worked out right now: the pricing engine did not answer ({tried.reason}). "
                   "Try again in a minute",
        )
    preview = notes.preview(tried)
    if preview is None:
        raise HTTPException(
            status_code=404,
            detail=f"Player {req.player_id} is not in the live projection: no game this season and no preseason line",
        )
    return NotePreviewResponse(status="success", message="Preview computed; nothing was saved", data=preview)


# A note's rebuild that meets another projection run waits for it, this often and this long
REBUILD_ATTEMPTS = 4
REBUILD_RETRY_SECONDS = 5.0


async def _rebuild_live(player_id: int) -> NoteSaved:
    """Rebuild the day's live projection after a write, so the board reads the
    note at once. A rebuild that did not happen (before the day turns, before
    last night's box scores are in with no snapshot stored yet, out of season,
    or a failure) does not undo the write: the morning's run reads the note
    anyway. Not `force`: a forced run skips the wait for last night's box
    scores, and the snapshot it stored would be the one the morning keeps.

    A rebuild that finds another projection run going (the morning's, or
    another save) is skipped, and that run may have read the notes before this
    write and stored a snapshot the morning would then keep. It is tried again
    once that run is done, a few times."""
    async with engine_told("a season note was changed"):     # it reads the notes too, whatever the run does
        for attempt in range(REBUILD_ATTEMPTS):
            if attempt:
                await asyncio.sleep(REBUILD_RETRY_SECONDS)  # noqa: TID251 for the projection run that is going to end
            result = await run_pipeline("live_projection", options={"rebuild": True})
            if result.status not in (ApiStatus.SKIPPED, ApiStatus.SKIPPED.value):
                break
    ok = result.status in (ApiStatus.SUCCESS, ApiStatus.SUCCESS.value)
    rebuilt = ok and bool(result.records_processed)
    if not rebuilt:
        log.warning("live_projection_rebuild_skipped", player_id=player_id, message=result.message, error=result.error)
    return NoteSaved(player_id=player_id, rebuilt=rebuilt, pipeline=result)


# What a pipeline run that failed answers with
_FAILED = (ApiStatus.ERROR, ApiStatus.ERROR.value, ApiStatus.SERVER_ERROR, ApiStatus.SERVER_ERROR.value)


# What a save and a retire say about the day's projection: on its next run (`later`), after a
# rebuild that never got past another run (`busy`), and after one that failed (`failed`). A saved
# note can be saved again. A retired one can't be retired again (it is retired, and the route
# would answer 404), and saving it would bring it back: the projection is rebuilt without
# touching the note, by hand from the Live Projection pipeline's page or by the next morning
_REBUILT_LATER = "a run of Live Projection from its pipeline page, or tomorrow morning's"
_SAVED = {
    "later": "reads it",
    "busy": "today's projection may not have it yet, so save it again in a minute",
    "failed": "today's projection does not have the change yet, so save it again in a minute",
}
_RETIRED = {
    "later": "drops it",
    "busy": ("the note stays retired, and if today's projection still reads it, "
             f"it drops it when it is next rebuilt ({_REBUILT_LATER})"),
    "failed": f"the note stays retired, and today's projection drops it when it is next rebuilt ({_REBUILT_LATER})",
}


def _rebuild_message(done: str, saved: NoteSaved, says: dict[str, str]) -> str:
    """What a save or a retire says about the day's projection. A rebuild that
    never got past another run is said plainly: that run may have stored a
    morning without this change, and the day's ticks keep a stored morning.
    So is one that failed (the pricing engine builds the projection, and there
    is no other model behind it): the stored morning is still the one without
    this change. What to do about either is not the same after a save and
    after a retire (`_SAVED`, `_RETIRED`)."""
    if saved.rebuilt:
        return f"Note {done} and the live projection rebuilt"
    if saved.pipeline is not None and saved.pipeline.status in (ApiStatus.SKIPPED, ApiStatus.SKIPPED.value):
        return f"Note {done}, but another projection run was going the whole time: {says['busy']}"
    if saved.pipeline is not None and saved.pipeline.status in _FAILED:
        # The run failed: most often the pricing engine, which builds the projection, did not
        # answer. A morning already stored stays as it was until something rebuilds it
        return f"Note {done}, but the live projection could not be rebuilt just now: {says['failed']}"
    return f"Note {done}; the live projection {says['later']} on its next run"


@router.put("/{player_id}/note", response_model=NoteSavedResponse)
async def save_note(body: NoteSave, player_id: int = _PLAYER_ID) -> NoteSavedResponse:
    """
    Make the body the player's live season note. His previous note is kept and
    marked superseded; his preseason adjustment is not touched. Then rebuild
    the day's live projection.

    The note is read again on its review date (two weeks on when the body does
    not say): past that day it is no longer applied.
    """
    season = settings.nba_season
    today = notes.today_et()
    if body.depends_on_player_id == player_id:
        raise HTTPException(status_code=422, detail="A note cannot depend on the player it is about")
    if body.review_date is not None and body.review_date < today:
        raise HTTPException(status_code=422, detail="The review date has already passed")

    def write() -> ProjectionAdjustment:
        if not editor.player_exists(player_id):
            raise HTTPException(status_code=404, detail=f"No player {player_id}")
        if body.depends_on_player_id is not None and not editor.player_exists(body.depends_on_player_id):
            raise HTTPException(status_code=422, detail=f"No player {body.depends_on_player_id} to depend on")
        evidence, missing = notes.evidence_for(body.evidence_news_ids)
        if missing:
            raise HTTPException(status_code=422, detail=f"No stored news item {', '.join(str(i) for i in missing)}")
        return ProjectionAdjustment.record(player_id, season, **notes.note_fields(body, today, evidence))

    record = await run_in_db_thread(write)
    log.info("projection_note_saved", player_id=player_id, adjustment_id=record.id, kind=body.kind,
             author=body.author, review_date=str(record.review_date))

    saved = await _rebuild_live(player_id)
    history = await run_in_db_thread(editor.adjustment_history, player_id, season, engine_client_from_settings(settings))
    saved.note = next((entry for entry in history if entry.id == record.id), None)
    return NoteSavedResponse(
        status="success",
        message=_rebuild_message("saved", saved, _SAVED),
        data=saved,
    )


@router.delete("/{player_id}/note", response_model=NoteSavedResponse)
async def retire_note(player_id: int = _PLAYER_ID) -> NoteSavedResponse:
    """
    Withdraw the player's live season note without a replacement (the row is
    kept, marked retired), then rebuild the day's live projection.
    """
    season = settings.nba_season
    retired = await run_in_db_thread(ProjectionAdjustment.retire, player_id, season, SCOPE_SEASON)
    if not retired:
        raise HTTPException(status_code=404, detail=f"Player {player_id} has no live season note for {season}")
    log.info("projection_note_retired", player_id=player_id)

    saved = await _rebuild_live(player_id)
    return NoteSavedResponse(
        status="success",
        message=_rebuild_message("retired", saved, _RETIRED),
        data=saved,
    )


@router.get("/{player_id}/news", response_model=PlayerNewsResponse)
async def get_player_news(player_id: int = _PLAYER_ID) -> PlayerNewsResponse:
    """The player's stored news of the last three weeks, newest first: the
    items a season note can cite as its evidence."""
    items = await run_in_db_thread(notes.recent_news, player_id)
    return PlayerNewsResponse(
        status="success",
        message=f"{len(items)} item(s)",
        data=PlayerNews(player_id=player_id, items=items),
    )


# ---- the analyst ---------------------------------------------------------------------------


@router.get("/analyst", response_model=AnalystDigestResponse)
async def get_analyst_digest(
    day: Optional[date] = Query(None, description="The morning to show. Omit for the newest with reads."),
) -> AnalystDigestResponse:
    """
    The analyst's morning: every read with why the screen picked the player,
    what the read came to, the note it left with the stored items it rests on,
    and what it says against a note written by hand. Beside each, the player
    without the analyst's notes (`plain`) and with them applied (`noted`).
    `in_shadow` says which of the two everybody saw that morning: the plain
    one in shadow, the noted one once the analyst is live; the other is the
    second projection and boards, which nothing else reads. `moved` is the
    widest moves between the two points boards that morning, and `spend` the
    month's bill for reads from the backend's ledger.

    To overrule a read, save a note of your own: a note written by hand is
    the one applied wherever a player has both.
    """
    season = settings.nba_season
    month = await asyncio.to_thread(analyst_client_from_settings(settings).month)
    digest = await run_in_db_thread(analyst_digest.build, season, day, month, notes.today_et(),
                                    engine_client_from_settings(settings))
    reads = len(digest.reads)
    return AnalystDigestResponse(
        status="success",
        message=f"{reads} read(s) on {digest.as_of.isoformat()}" if digest.as_of else "The analyst has not run yet",
        data=digest,
    )
