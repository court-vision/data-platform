"""
When the pricing model's numbers are fitted again, and what has to happen before a refit is priced from:
nobody presses anything (the Backboard row "Pricing model that tests and tunes itself", step 5).

    refit   the model_refit pipeline. When the engine carries a file no refit was made of, when four weeks
            of nights are in since the newest one, or after two weeks when something has been wrong with the
            lines for weeks (`model_scores.findings`). Never while a refit is on trial.
    trial   the model_trial pipeline. A refit that passed on past seasons is held to the numbers in force on
            each night since it was made. After a week of them it is adopted, or it did harm and never is.

Both follow from the nights that are scored (nba.model_scores), so they are asked for once a morning, right
after the scores: by the morning's flow (services/morning_flow.py) and by the daily-rankings trigger. A
morning with neither to do runs neither.

A refit that was adopted by hand, or gone back from, is out of this for good: the next one is made when its
nights are in.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Optional

from cv_core.db.models.pipeline_run import PipelineRun
from cv_core.logging import get_logger
from cv_core.nba_calendar import EASTERN
from peewee import fn

from core.settings import settings
from db.models.nba import ModelScore, ModelVersion, MorningInputs
from services import model_versions
from services.model_scores import findings, stored_nights

REFIT, TRIAL = "model_refit", "model_trial"
# What a run that nobody pressed is started with: it looks once more whether it is due, under its lock
UNASKED = {"unasked": True}

# Nights since the newest refit before the next: four weeks of games move the numbers by little, and a
# finding is read off four weeks too, so half of them can already say a refit did not mend it.
REFIT_NIGHTS = 28
FINDING_NIGHTS = 14

log = get_logger("model_tuning")


def next_run(since: datetime) -> Optional[str]:
    """The pipeline that has work this morning, by name; none when neither has, or when one has run
    since the morning began (`since`, UTC). Blocking: the database, and the engine for its file."""
    if any(PipelineRun.count_since(name, since.astimezone(timezone.utc).replace(tzinfo=None)) for name in (REFIT, TRIAL)):
        return None
    if not ModelVersion.table_exists():
        return None                             # the backend's migration 0086 has not been applied yet
    try:
        file = model_versions.engine_file()
    except model_versions.EngineSilent as exc:
        log.warning("model_tuning_engine_silent", reason=str(exc))
        return None                             # asked again tomorrow
    if (version := model_versions.on_trial(file)) is not None:
        return TRIAL if untried_nights(version) else None
    return REFIT if refit_due(file) else None


def went_live(since: datetime) -> bool:
    """Whether a refit was put in force after `since` (UTC), so the engine has other numbers to read."""
    V = ModelVersion
    return V.table_exists() and V.select().where(V.adopted_at >= since).exists()


def refit_due(file: str) -> bool:
    """Whether the numbers of the engine's file are to be fitted again."""
    newest = ModelVersion.select().where(ModelVersion.base == file).order_by(ModelVersion.id.desc()).first()
    if newest is None:
        return True
    nights = len(_scored_since(newest))
    return nights >= REFIT_NIGHTS or (nights >= FINDING_NIGHTS and bool(findings(stored_nights(settings.nba_season))))


def trial_nights(version: ModelVersion) -> list[date]:
    """The nights a refit can be tried on: over and scored, not seen by it, and with their morning saved. A
    morning built again after a game of its own day was over has that game in it, so it says nothing of
    what either set of numbers would have said before it."""
    M = MorningInputs
    before_tip = fn.jsonb_array_length(M.inputs["finished"].as_json()) == 0
    saved = {day for (day,) in M.select(M.as_of_date).where((M.season == settings.nba_season) & before_tip).tuples()}
    return [day for day in _scored_since(version) if day in saved]


def untried_nights(version: ModelVersion) -> list[date]:
    """Those its trial has not been told of yet."""
    tried = set((version.trial or {}).get("nights", ()))
    return [day for day in trial_nights(version) if day.isoformat() not in tried]


def _scored_since(version: ModelVersion) -> list[date]:
    """This season's scored nights that a refit did not see, oldest first."""
    S = ModelScore
    rows = (S.select(S.game_date)
            .where((S.season == settings.nba_season) & (S.days_ahead == 0) & (S.game_date > _saw_through(version.created_at)))
            .order_by(S.game_date).tuples())
    return [day for (day,) in rows]


def _saw_through(made_at: datetime) -> date:
    """The last day whose games a refit made then may have been fitted on. One made in the morning has the
    night before; one made after noon ET may have caught some of the day's own."""
    made = made_at if made_at.tzinfo else made_at.replace(tzinfo=timezone.utc)
    return (made.astimezone(EASTERN) - timedelta(hours=12)).date()
