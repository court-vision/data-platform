"""
Baseball's facts, from ESPN: who plays where and how he is, the schedule, who is to start on the mound, what ESPN expects of
everybody over the rest of the season, whom it says to draft, and every player's line of every game.

Two requests, and rows that say nothing new are left alone, so it can run every hour. **ESPN keeps no projection and no draft
list of a day that has passed**, so a day it doesn't run is one we never have. By hand, `seasons` loads the lines of whole seasons: the tables are
empty of them before the first such run. That is also how days are made up for that were missed, and how a game is corrected
that was stopped and finished weeks later: an hour's run reads the lines of each team's last four games.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from datetime import datetime, timezone

from cv_core.sports.mlb import MLB
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from sources.espn_mlb import EspnMlbExtractor
from services.facts.transformers import mlb
from services.facts import mlb_store

#: The first season whose lines ESPN has right: those of 2018 don't add up to its own totals
SEASONS_FROM = 2019
#: ESPN lists some 3,500 to 5,700 players. An answer with far fewer isn't the list, and going by it would take everybody else
#: off his team
FEWEST_PLAYERS = 1500


class MlbFactsPipeline(BasePipeline):
    config = PipelineConfig(
        name="mlb_facts",
        display_name="Baseball: the facts",
        description="ESPN's baseball players, injuries, schedule, starting pitchers, projections, draft lists and every player's line of every game",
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
        lines = mlb.player_games(listed, season, schedule)
        written = {"players": mlb_store.store_listed(players), "player_games": mlb_store.store_player_games(lines)}
        games = self._games(schedule, season, now, mlb.sat_out(lines))
        written["games"] = mlb_store.store_games(games, season)
        written["starters"] = mlb_store.store_starters(mlb.starters(listed), games, now)
        # a projection and a draft list are filed by their day alone, so there are none of a season that ended last year
        day = MLB.today(now)
        if day.year == season:
            written["projections"] = mlb_store.store_projections(mlb.projections(listed, season), day)
            written["draft_market"] = mlb_store.store_draft_market(mlb.draft_market(listed), day)
        ctx.increment_records(sum(written.values()))
        ctx.log.info("mlb_facts_stored", season=season, period=period, listed=len(players), **written)

    @staticmethod
    def _games(schedule: Mapping[int, mlb.Row], season: int, now: datetime, sat_out: Mapping[int, int]) -> list[dict]:
        """The schedule, once the lines that say who played are stored."""
        return mlb.games(schedule, season, now, mlb_store.statuses(season), mlb_store.played(season), sat_out)

    def _whole_season(self, ctx: PipelineContext, season: int) -> None:
        schedule = mlb.schedule(self.espn.pro_teams(season))
        written, sat_out = {"players": 0, "player_games": 0}, Counter()
        for listed in self.espn.season(season):
            lines = mlb.player_games(listed, season, schedule)
            sat_out += mlb.sat_out(lines)
            written["players"] += mlb_store.store_known(mlb.players(listed))
            written["player_games"] += mlb_store.store_player_games(lines)
        written["games"] = mlb_store.store_games(self._games(schedule, season, datetime.now(timezone.utc), sat_out), season)
        ctx.increment_records(sum(written.values()))
        ctx.log.info("mlb_season_stored", season=season, **written)
