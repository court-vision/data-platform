"""
Model Trial Pipeline: a refit beside the numbers in force, on nights nobody had seen.

A refit that passed on past seasons (pipelines/model_refit.py) is not priced from yet. Each morning this has
the engine price the nights since it was made on both sets of numbers and hold them to each other
(`EngineClient.trial`), and stores how it stands on the version's row. After a week of nights the engine says
it held, and it is adopted here and priced from at the engine's next build; or it did harm, and it stays
where it is for good. The owner hears of one that went live by email, and can go back from it on the
dashboard's Refits page.

James, 2026-12-25: "if a refit passes whatever statistical measure you put in place, I'm fine with them going
live automatically".

Started when a refit on trial has a new night (services/model_tuning.py says when), so never without work.
"""

from __future__ import annotations

from datetime import date, timedelta

from cv_core.logging import get_correlation_id
from cv_core.scoring_vocab import DEFAULT_POINT_WEIGHTS

from core.settings import settings
from db.models.nba import ModelVersion
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from services import model_tuning, model_versions
from services.alert_service import AlertEvent, get_alert_service
from services.engine_client import engine_client_from_settings

PAGE = "https://data.courtvision.dev/model/versions"


class ModelTrialFailed(RuntimeError):
    """The engine did not hold the refit to the numbers in force. Its trial stands where it stood."""


class ModelTrialPipeline(BasePipeline):
    """Hold the refit on trial to the numbers in force on the nights since, and adopt it once it held."""

    config = PipelineConfig(
        name="model_trial",
        display_name="Model Trial",
        description="A refit of the pricing model beside the live numbers on new games: after a week it goes live, or never",
        target_table="nba.model_versions",
        category=PipelineCategory.SCHEDULED,
        trigger_slug="model-trial",
        timeout_seconds=300,
    )

    def __init__(self):
        super().__init__()
        self.engine = engine_client_from_settings()

    def execute(self, ctx: PipelineContext) -> None:
        file = model_versions.engine_file(self.engine)
        version = model_versions.on_trial(file)
        nights = model_tuning.trial_nights(version) if version else []
        if version is None or not nights:
            ctx.log.info("model_trial_nothing_to_try", version=version.id if version else None)
            return
        found = self.engine.trial(version.id, settings.nba_season, nights, DEFAULT_POINT_WEIGHTS,
                                  correlation_id=get_correlation_id())
        if found.trial is None:
            ctx.increment_failed(1, f"engine:{found.reason}")
            raise ModelTrialFailed(f"the engine did not try version {version.id} ({found.reason})")
        trial = found.trial
        if not model_versions.tried(version.id, file, trial):
            ctx.log.info("model_trial_overtaken", version=version.id)     # one was adopted or dropped meanwhile
            return
        ctx.increment_records()
        ctx.log.info("model_trial_stored", version=version.id, outcome=trial["outcome"], nights=len(trial["nights"]),
                     takes=trial["takes"])
        if trial["outcome"] == "held":
            self._tell(version, [date.fromisoformat(day) for day in trial["nights"]])

    @staticmethod
    def _tell(version: ModelVersion, nights: list[date]) -> None:
        """One email: the prices are worked out on other numbers from here on."""
        points = next((mark["gain"] for mark in version.board
                       if (mark["when"], mark["figure"]) == ("tonight", "points")), None)
        closer = f" ({points:.2%} closer on tonight's points)" if points and points > 0 else ""
        get_alert_service().notify(AlertEvent(
            key=f"model_live:{version.id}",
            severity="notice",
            title=f"The pricing model tuned itself: refit {version.id} is live",
            body=(f"Its numbers did better on {len(version.seasons)} past seasons they had not seen{closer}, then did "
                  f"no harm on {len(nights)} new nights beside the live ones, {nights[0]:%b} {nights[0].day} to "
                  f"{nights[-1]:%b} {nights[-1].day}. Prices are worked out on them from now on. What moved, and "
                  f"Go back: {PAGE}?version={version.id}"),
            dedupe=timedelta(days=1),
        ))
