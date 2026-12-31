"""
Model Refit Pipeline: the pricing model's numbers fitted again on past seasons.

The model's rules are code in the engine, and the 140 or so numbers in them
were fitted. This asks the engine what they should be by every season stored
(`EngineClient.refit`), and stores the answer in nba.model_versions with how it
did on the seasons it had not seen. One that passes the engine's gate is then
tried on new games (pipelines/model_trial.py) and goes live by itself once it
held, or when someone adopts it on the dashboard's Refits page before that; one
that does not pass can't be adopted.

Facts here, arithmetic in the engine: this says which seasons have games, what
a stat is worth in points (Court Vision's standard scoring, from cv-core) and
the coefficients a past season's preseason projection is made again on; the
engine reads the seasons from the tables itself.

Started after the morning's scores, when they call for one
(services/facts/model_tuning.py says when), and from the Refits page. Two or three
minutes, nearly all of it the engine's.
"""

from __future__ import annotations

from cv_core.db.models.nba.games import Game
from cv_core.logging import get_correlation_id
from cv_core.scoring_vocab import DEFAULT_POINT_WEIGHTS

from db.models.nba import ModelVersion
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.daily_rankings import today_et
from pipelines.injury_report_history import FIRST_SEASON
from services.facts.readiness import REGULAR_SEASON_PREFIX
from services.facts import model_tuning, model_versions
from services.clients.engine_client import engine_client_from_settings
from services.facts.projection_inputs import load_coefficients
from services.facts.projection_shapes import season_label


class ModelRefitFailed(RuntimeError):
    """The engine gave no refit. Nothing was stored."""


class ModelRefitPipeline(BasePipeline):
    """Have the pricing engine fit its numbers again, and store what it comes to."""

    config = PipelineConfig(
        name="model_refit",
        display_name="Model Refit",
        description="The pricing model's numbers fitted again on past seasons, and whether they may go live",
        target_table="nba.model_versions",
        category=PipelineCategory.SCHEDULED,
        tries=1,        # slow, and asked for again after the next morning's scores
        trigger_slug="model-refit",
        timeout_seconds=1200,
    )

    def __init__(self):
        super().__init__()
        self.engine = engine_client_from_settings()

    def execute(self, ctx: PipelineContext) -> None:
        if ctx.options.get("unasked") and not model_tuning.refit_due(model_versions.engine_file(self.engine)):
            ctx.log.info("model_refit_not_due")     # another run made one between the look and this one's turn
            return
        found = self.engine.refit(self._seasons(), DEFAULT_POINT_WEIGHTS, load_coefficients(),
                                  correlation_id=get_correlation_id())
        if found.refit is None:
            ctx.increment_failed(1, f"engine:{found.reason}")
            raise ModelRefitFailed(f"the engine gave no refit ({found.reason})")
        version = ModelVersion.create(**found.refit, pipeline_run_id=ctx.run_id)
        ctx.increment_records()
        ctx.log.info("model_refit_stored", version=version.id, held_to=version.held_to, verdict=version.verdict,
                     passes=version.passes, moved=len(version.moved))

    @staticmethod
    def _seasons() -> list[str]:
        """Every season with a regular-season night behind it, as far back as the injury reports go: what a
        past morning is priced on."""
        started = (
            Game.select(Game.season)
            .where((Game.season >= season_label(FIRST_SEASON)) & (Game.game_date < today_et())
                   & Game.game_id.startswith(REGULAR_SEASON_PREFIX))
            .distinct()
        )
        return sorted(season for (season,) in started.tuples())
