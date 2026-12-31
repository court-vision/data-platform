"""
Player Ownership Pipeline

Fetches ESPN fantasy ownership percentages for all players and records
daily snapshots, regardless of whether players had games that day.
"""

from cv_core.db.models.nba import Player, PlayerOwnership
from pipelines.base import BasePipeline
from pipelines.config import PipelineConfig, PipelineCategory
from pipelines.context import PipelineContext
from pipelines.extractors import ESPNExtractor


class PlayerOwnershipPipeline(BasePipeline):
    """
    Fetch ESPN ownership data for all players and record daily snapshots.

    This pipeline runs independently from game stats so that ownership
    data is captured for every player every day, not just those who played.
    """

    config = PipelineConfig(
        name="player_ownership",
        display_name="Player Ownership",
        description="Fetches ESPN fantasy ownership percentages for all players",
        target_table="nba.player_ownership",
        category=PipelineCategory.POST_GAME,
        only_now=True,
        trigger_slug="player-ownership",
    )

    def __init__(self):
        super().__init__()
        self.espn_extractor = ESPNExtractor()

    def execute(self, ctx: PipelineContext) -> None:
        """Execute the player ownership pipeline."""
        snapshot_date = ctx.game_date()

        ctx.log.info("fetching_espn_ownership", snapshot_date=str(snapshot_date))

        espn_data = self.espn_extractor.get_player_data()
        ctx.log.info("espn_data_fetched", player_count=len(espn_data))

        by_espn_id = {
            player.espn_id: player
            for player in Player.select().where(Player.espn_id.in_([info["espn_id"] for info in espn_data.values()]))
        }

        for normalized_name, info in espn_data.items():
            rost_pct = info.get("rost_pct")
            if rost_pct is None:
                continue

            # Else by his ESPN id: ESPN and the NBA don't write every name alike ("Bobby Portis", "Bobby Portis Jr.").
            # Not the id first, because another row can hold it by mistake (`espn_id_taken` in player_game_stats)
            player = Player.find_by_name(normalized_name) or by_espn_id.get(info["espn_id"])
            if player is None:
                continue

            PlayerOwnership.record_ownership(
                player_id=player.id,
                snapshot_date=snapshot_date,
                rost_pct=rost_pct,
                pipeline_run_id=ctx.run_id,
            )
            ctx.increment_records()

        ctx.log.info("ownership_snapshot_complete", records=ctx.records_processed)
