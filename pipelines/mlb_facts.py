"""
Baseball's facts, from ESPN: who plays where and how he is, the schedule, who is to start on the mound, what ESPN expects of
everybody over the rest of the season, and every player's line of every game.

Two requests, and rows that say nothing new are left alone, so it can run every hour. **ESPN keeps no projection of a day that
has passed**, so a day it doesn't run is one we never have. By hand, `seasons` loads the lines of whole seasons: the tables are
empty of them before the first such run. A game that is stopped and finished weeks later is corrected that way too, since only
the last few days' lines are read otherwise.
"""

from __future__ import annotations

from datetime import datetime, timezone

from cv_core.sports.mlb import MLB
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.extractors.espn_mlb import EspnMlbExtractor
from pipelines.transformers import mlb
from services import mlb_store

#: The first season whose lines ESPN has right: those of 2018 don't add up to its own totals
SEASONS_FROM = 2019
#: ESPN lists some 3,500 to 5,700 players. An answer with far fewer isn't the list, and going by it would take everybody else
#: off his team
FEWEST_PLAYERS = 1500


class MlbFactsPipeline(BasePipeline):
    config = PipelineConfig(
        name="mlb_facts",
        display_name="Baseball: the facts",
        description="ESPN's baseball players, injuries, schedule, starting pitchers, projections and every player's line of every game",
        target_table="mlb.player_games",
        category=PipelineCategory.SCHEDULED,
        trigger_slug="mlb-facts",
        timeout_seconds=1800,
    )

    def __init__(self) -> None:
        super().__init__()
        self.espn = EspnMlbExtractor()

    def execute(self, ctx: PipelineContext) -> None:
        seasons = sorted(set(ctx.options.get("seasons") or ()))
        for season in seasons:
            self._whole_season(ctx, season)
        if not seasons:
            self._today(ctx)

    def _today(self, ctx: PipelineContext) -> None:
        now = datetime.now(timezone.utc)
        season, period = self.espn.now()
        schedule = mlb.schedule(self.espn.pro_teams(season))
        listed = self.espn.players(season, period)
        players = mlb.players(listed)
        if len(players) < FEWEST_PLAYERS:
            raise RuntimeError(f"ESPN listed {len(players)} baseball players, which can't be all of them")
        written = {"players": mlb_store.store_listed(players),
                   "player_games": mlb_store.store_player_games(mlb.player_games(listed, season, schedule))}
        games = mlb.games(schedule, season, mlb_store.played(season), now)
        written["games"] = mlb_store.store_games(games, season)
        written["starters"] = mlb_store.store_starters(mlb.starters(listed), games, now)
        # a projection is filed by its day alone, so one of a season that ended last year has none
        day = MLB.today(now)
        if day.year == season:
            written["projections"] = mlb_store.store_projections(mlb.projections(listed, season), day)
        ctx.increment_records(sum(written.values()))
        ctx.log.info("mlb_facts_stored", season=season, period=period, listed=len(players), **written)

    def _whole_season(self, ctx: PipelineContext, season: int) -> None:
        schedule = mlb.schedule(self.espn.pro_teams(season))
        written = {"players": 0, "player_games": 0}
        for listed in self.espn.season(season):
            written["players"] += mlb_store.store_known(mlb.players(listed))
            written["player_games"] += mlb_store.store_player_games(mlb.player_games(listed, season, schedule))
        written["games"] = mlb_store.store_games(mlb.games(schedule, season, mlb_store.played(season), datetime.now(timezone.utc)), season)
        ctx.increment_records(sum(written.values()))
        ctx.log.info("mlb_season_stored", season=season, **written)
