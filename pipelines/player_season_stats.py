"""
Cumulative Player Stats Pipeline

Updates cumulative season stats for players who played, then refreshes the
materialized rankings copy the public API reads.

A season row is written when a player's games played move, so a player has one
row per game. The NBA also edits a line after the game (a turnover taken back,
a steal given to someone else), and the leaders feed and the game log do not
take an edit at the same moment: a row written on the night can hold a total
his game lines no longer add up to (2026-12-06: Ty Jerome and Walter Clayton
Jr., a turnover more than their lines), and nothing read the feed for him again
until his next game. So each night the players whose games played did not move
are compared too, and one whose totals did has his newest row rewritten where
it stands (`_follow_corrections`): the same night, the same games, the league's
present word on them.

That holds the season rows to the leaders feed, as player_game_stats holds the
game lines to the game log. Where those two feeds of the NBA's disagree about a
game and go on disagreeing (those same two players: the turnover is in the
totals to this day and not in the log), the batch's run ends by asking the
game's box score which of them it sides with (`_settle_from_box_scores`,
pipelines/box_score_settlement.py). Here, because this is the first moment of
the night both tables are as their sources have them, and before the rolling
averages are built from the lines.
"""

from datetime import date, datetime
from typing import Optional

import pytz
from peewee import fn

from cv_core.nba_calendar import EASTERN
from cv_core.season import season_for_date
from cv_core.db.models.nba import Player, PlayerSeasonStats
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from pipelines.base import BasePipeline, DataNotReady
from pipelines.box_score_settlement import (
    ESPN_BOX_SCORE,
    NBA_BOX_SCORE,
    BoxScores,
    espn_box_score,
    nba_box_score,
    settle_from_box_scores,
)
from pipelines.config import PipelineConfig, PipelineCategory
from pipelines.context import PipelineContext
from pipelines.extractors import ESPNExtractor, NBAApiExtractor
from pipelines.extractors.espn_box_score import ESPNBoxScoreExtractor
from pipelines.rankings_view import refresh_rankings
from pipelines.readiness import REGULAR_SEASON_PREFIX, regular_season_game_rows
from pipelines.transformers import normalize_name, calculate_fantasy_points


# The counting totals a season row holds, by the leaders feed's column. These
# are what a correction is recognised by. Minutes are stored beside them and
# rewritten with them, but do not start a rewrite on their own.
TOTALS = {
    "pts": "PTS", "reb": "REB", "ast": "AST", "stl": "STL", "blk": "BLK", "tov": "TOV",
    "fgm": "FGM", "fga": "FGA", "fg3m": "FG3M", "fg3a": "FG3A", "ftm": "FTM", "fta": "FTA",
}


# Why a run is partial when its season rows are written and the box score pass
# after them broke (the failure reason counted).
SETTLEMENT_FAILED = "box_score_settlement_failed"


def season_totals(player: dict) -> dict:
    """A leaders-feed row's counting totals, under the season table's column names."""
    return {column: player[key] for column, key in TOTALS.items()}


class PlayerSeasonStatsPipeline(BasePipeline):
    """
    Update cumulative season stats for players who played.

    This pipeline:
    1. Fetches ESPN player data for roster percentages
    2. Fetches NBA league leaders with season totals
    3. Compares with previous records to find players who played
    4. Inserts new season stats records
    5. Rewrites the newest row of a player whose totals moved without a game
    6. Settles from the box score a game line the totals and the game log
       still disagree about
    7. Refreshes the nba.rankings materialized view the API reads
    """

    config = PipelineConfig(
        name="player_season_stats",
        display_name="Player Season Stats",
        description="Updates season totals for players who played yesterday",
        target_table="nba.player_season_stats",
        category=PipelineCategory.POST_GAME,
        only_now=True,      # the season's totals as they stand
        trigger_slug="cumulative-player-stats",
        depends_on=("player_game_stats",),
        reprices=True,      # and by then the night's game log is in, which it reads as well
    )

    def __init__(self):
        super().__init__()
        self.espn_extractor = ESPNExtractor()
        self.nba_extractor = NBAApiExtractor()

    def _roster_percentages(self, ctx: PipelineContext) -> Optional[dict]:
        """ESPN ownership keyed by normalized name, or None when ESPN is unreachable.

        Deliberately non-fatal. This pipeline's actual product is season totals
        from the NBA API; ESPN only supplies `rost_pct`, which nothing reads at
        runtime (the ownership endpoints serve `nba.player_ownership`, written by
        its own pipeline). Letting an ownership lookup abort the run means losing
        the totals too.

        That is not hypothetical: ESPN publishes one season at a time and 404s
        the rest, so from the August rollover until it opens the new season every
        call here fails. Before this, that took the season stats with it.
        """
        try:
            data = self.espn_extractor.get_player_data()
            ctx.log.info("espn_data_fetched", player_count=len(data))
            return data
        except Exception as e:
            ctx.log.warning(
                "espn_ownership_unavailable",
                error=type(e).__name__,
                detail=str(e)[:200],
            )
            return None

    def _latest_gp(self, season: str) -> dict[int, int]:
        """Each player's games played on his newest season row this season.

        Without the season filter the first runs after rollover would compare
        against last season's totals and never detect new games.
        """
        subquery = (
            PlayerSeasonStats.select(
                PlayerSeasonStats.player_id,
                fn.MAX(PlayerSeasonStats.as_of_date).alias("max_date"),
            )
            .where(PlayerSeasonStats.season == season)
            .group_by(PlayerSeasonStats.player_id)
        )

        latest_records = (
            PlayerSeasonStats.select(PlayerSeasonStats.player_id, PlayerSeasonStats.gp)
            .join(
                subquery,
                on=(
                    (PlayerSeasonStats.player_id == subquery.c.player_id)
                    & (PlayerSeasonStats.as_of_date == subquery.c.max_date)
                ),
            )
            .where(PlayerSeasonStats.season == season)
        )
        return {record.player_id: record.gp for record in latest_records}

    def _latest_rows(self, season: str, player_ids: set[int]) -> list[PlayerSeasonStats]:
        """These players' newest season rows this season, with the totals they hold."""
        if not player_ids:
            return []
        newest = (
            PlayerSeasonStats.select(
                PlayerSeasonStats.player_id,
                fn.MAX(PlayerSeasonStats.as_of_date).alias("max_date"),
            )
            .where(
                (PlayerSeasonStats.season == season)
                & PlayerSeasonStats.player_id.in_(list(player_ids))
            )
            .group_by(PlayerSeasonStats.player_id)
        )
        return list(
            PlayerSeasonStats.select(
                PlayerSeasonStats.id,
                PlayerSeasonStats.player_id,
                PlayerSeasonStats.as_of_date,
                PlayerSeasonStats.gp,
                *(getattr(PlayerSeasonStats, column) for column in TOTALS),
            )
            .join(
                newest,
                on=(
                    (PlayerSeasonStats.player_id == newest.c.player_id)
                    & (PlayerSeasonStats.as_of_date == newest.c.max_date)
                ),
            )
            .where(PlayerSeasonStats.season == season)
        )

    def _rewrite_totals(self, row_id: int, values: dict) -> None:
        """Put new totals on one season row, leaving its night, team and ownership."""
        (
            PlayerSeasonStats.update(**values, updated_at=datetime.utcnow())
            .where(PlayerSeasonStats.id == row_id)
            .execute()
        )

    def _follow_corrections(self, ctx: PipelineContext, season: str, unchanged: dict[int, dict]) -> None:
        """Rewrite the newest row of each player whose totals moved without a game.

        `unchanged` is the leaders feed's row for every player whose games
        played equal his newest season row's. Same games, different totals: the
        NBA has edited one of them since the row was written. The row keeps its
        night, its team and its ownership figure (all three are facts about
        that night) and takes the feed's totals and the fantasy points they
        make. Who it was and what moved is logged, a line per player.

        Only the nightly batch does this, after its own inserts. The batch
        starts once every game of the night is final and runs this pipeline
        after the night's game lines are stored, and that matters: the
        readiness check reads which rows were written before the night's first
        tip-off (`_gp_before_tip_off`), and a rewrite is a write. Made during
        the slate, by a backfill or a run asked for by hand, it would take a
        player's newest row out of that reading for the rest of the night, and
        a player the feed had not caught up on would pass as caught up.
        """
        corrected = 0
        for row in self._latest_rows(season, set(unchanged)):
            player = unchanged[row.player_id]
            if row.gp != player["GP"]:
                continue
            totals = season_totals(player)
            changed = {
                column: f"{getattr(row, column)} -> {now}"
                for column, now in totals.items()
                if getattr(row, column) != now
            }
            if not changed:
                continue
            self._rewrite_totals(
                row.id,
                {
                    **totals,
                    "min": player["MIN"],
                    "fpts": calculate_fantasy_points(totals),
                    "pipeline_run_id": ctx.run_id,
                },
            )
            ctx.increment_records()
            corrected += 1
            ctx.log.info(
                "season_totals_corrected",
                player_id=row.player_id,
                player=player["PLAYER"],
                as_of_date=str(row.as_of_date),
                gp=row.gp,
                changed=changed,
            )
        ctx.log.info("season_totals_compared", players=len(unchanged), corrected=corrected)

    def _box_scores(self, ctx: PipelineContext) -> list[BoxScores]:
        """The box scores a night's settlement may ask, in the order it asks them: the NBA's own, then ESPN's."""
        espn = ESPNBoxScoreExtractor()
        return [
            BoxScores(NBA_BOX_SCORE, lambda game_id: nba_box_score(self.nba_extractor, game_id), ctx.log),
            BoxScores(ESPN_BOX_SCORE, lambda game_id: espn_box_score(espn, game_id), ctx.log),
        ]

    def _settle_from_box_scores(self, ctx: PipelineContext, season: str, night: date) -> None:
        """Ask the box score about each game line the season totals and the game log still disagree on.

        The rules are in pipelines/box_score_settlement.py. The season rows
        are written by now, and they are what this run is for: nothing here
        fails it. A box score that cannot be read leaves its line for the next
        night's run; a fault in the pass itself is ours to fix (so it goes to
        Sentry), makes the run partial and stores nothing.

        Only the nightly batch. It runs this pipeline after player_game_stats
        has stored the night and compared the season's lines with the log, so
        both tables are as their sources have them tonight. A backfill writes
        today's totals under an old date, and a gap measured there is between
        two different days.
        """
        try:
            settle_from_box_scores(ctx, season, night, self._box_scores(ctx))
        except Exception as exc:
            ctx.log.exception(
                "box_score_settlement_failed",
                season=season,
                night=str(night),
                error=f"{type(exc).__name__}: {exc}",
            )
            ctx.increment_failed(1, SETTLEMENT_FAILED)

    def _played_on(self, game_date: date) -> set[int]:
        """Players with a regular-season game row that night."""
        rows = PlayerGameStats.select(PlayerGameStats.player_id).where(
            (PlayerGameStats.game_date == game_date)
            & regular_season_game_rows(game_date)
        )
        return {row.player_id for row in rows}

    def _written_for(self, game_date: date, season: str) -> set[int]:
        """Players who already have a season row dated that night."""
        rows = PlayerSeasonStats.select(PlayerSeasonStats.player_id).where(
            (PlayerSeasonStats.as_of_date == game_date)
            & (PlayerSeasonStats.season == season)
        )
        return {row.player_id for row in rows}

    def _gp_before_tip_off(
        self, game_date: date, season: str, player_ids: set[int]
    ) -> Optional[dict[int, int]]:
        """Each player's highest games played on a season row written before the night began.

        "Written" is `updated_at`, not `as_of_date`: a backfill run during the
        slate writes totals that already hold some of tonight's games under an
        older date. None when the schedule has no tip-off time for the night.
        """
        first_tip = Game.get_earliest_game_time_on_date(game_date)
        if first_tip is None:
            return None
        # start_time_et is Eastern; updated_at is UTC, naive.
        tip_off_utc = (
            EASTERN.localize(datetime.combine(game_date, first_tip))
            .astimezone(pytz.utc)
            .replace(tzinfo=None)
        )
        rows = (
            PlayerSeasonStats.select(
                PlayerSeasonStats.player_id,
                fn.MAX(PlayerSeasonStats.gp).alias("gp"),
            )
            .where(
                (PlayerSeasonStats.season == season)
                & PlayerSeasonStats.player_id.in_(list(player_ids))
                & (PlayerSeasonStats.updated_at < tip_off_utc)
            )
            .group_by(PlayerSeasonStats.player_id)
        )
        return {row.player_id: row.gp for row in rows}

    def _games_logged_before(
        self, game_date: date, season: str, player_ids: set[int]
    ) -> dict[int, int]:
        """Each player's regular-season games in the log before that night, this season.

        A game id carries its kind and its season ("00225..." is a 2025-26
        regular-season game), so the count needs no dates. Rows without a game
        id are left out: an undercount lets a player through as before, where
        an overcount would hold the run all night for a game he never played.
        """
        prefix = REGULAR_SEASON_PREFIX + season[2:4]
        rows = (
            PlayerGameStats.select(
                PlayerGameStats.player_id,
                fn.COUNT(PlayerGameStats.id).alias("games"),
            )
            .where(
                PlayerGameStats.player_id.in_(list(player_ids))
                & (PlayerGameStats.game_date < game_date)
                & PlayerGameStats.game_id.startswith(prefix)
            )
            .group_by(PlayerGameStats.player_id)
        )
        return {row.player_id: row.games for row in rows}

    def _players_behind(
        self,
        game_date: date,
        season: str,
        incremented: set[int],
        api_gp: dict[int, int],
        known: set[int],
    ) -> tuple[set[int], set[int]]:
        """Who played that night, and which of them the API has not caught up on.

        The league leaders feed is a season dashboard and trails the game log:
        PlayerGameLogs can hold every game of the night while this feed is still
        missing the late ones, and the early games' increments made the run look
        like it had found the night's work. So the night's game log is the
        yardstick. Every player in it must show a new game played, either in
        this response (`incremented`) or on a season row an earlier run already
        wrote for the night.

        A new game, not the right number of them: after a night that never
        completed, a player on a back-to-back carries last night's increment
        and passes on it. Counting games since his last season row would close
        that, but a backfill writes today's totals under an old date, and from
        then on the count would never add up.

        The same backfill is why "no change since his newest row" is not the
        last word. Run during the slate, it writes a row under the old date
        that already holds tonight's early games, and from then on those
        players never change again and have no row dated tonight: the run
        would be held on every poll with the API fully caught up. So a player
        still behind is judged against the rows written before the night's
        first tip-off, which no run during the slate can have touched. On an
        ordinary night those are his newest rows and nothing changes. It is
        still a new game and not the right number: where the backfilled night
        was itself a game he played, he passes on that one, as above.

        A player with no season row yet (`known` is who has one) is in
        `incremented` whatever the API says, because there is nothing to
        compare his games played against. For him the game log is the
        baseline: the API has to count more games than the log held for him
        before the night. On his season debut that is any game at all.
        """
        played = self._played_on(game_date)
        behind = played - incremented
        if behind:
            behind -= self._written_for(game_date, season)
        if behind:
            before_tip_off = self._gp_before_tip_off(game_date, season, behind)
            if before_tip_off is not None:
                behind = {
                    player_id
                    for player_id in behind
                    if api_gp.get(player_id, 0) <= before_tip_off.get(player_id, 0)
                }
        without_a_row = (played & incremented) - known
        if without_a_row:
            logged = self._games_logged_before(game_date, season, without_a_row)
            behind |= {
                player_id
                for player_id in without_a_row
                if api_gp.get(player_id, 0) <= logged.get(player_id, 0)
            }
        return played, behind

    def execute(self, ctx: PipelineContext) -> None:
        """Execute the cumulative player stats pipeline."""
        game_date = ctx.game_date()

        season = season_for_date(game_date)

        ctx.log.info("fetching_data", date=str(game_date), season=season)

        # Roster percentages are enrichment; season totals come from the NBA API
        # below. None when ESPN could not be reached -- see _roster_percentages.
        espn_data = self._roster_percentages(ctx)

        # Fetch NBA league leaders
        api_data = self.nba_extractor.get_league_leaders(season)
        ctx.log.info("nba_data_fetched", player_count=len(api_data))

        db_gp_map = self._latest_gp(season)

        # Find players who played (GP changed) and prepare entries
        entries = {}
        unchanged: dict[int, dict] = {}
        api_gp: dict[int, int] = {}
        for player in api_data:
            player_id = player["PLAYER_ID"]
            current_gp = player["GP"]
            api_gp[player_id] = max(current_gp, api_gp.get(player_id, 0))

            # No new game, so no new row. His totals may still have moved
            # (a correction): settled below, once the night is complete.
            if player_id in db_gp_map and current_gp == db_gp_map[player_id]:
                unchanged[player_id] = player
                continue

            player_name = player["PLAYER"]
            normalized_name = normalize_name(player_name)
            # 0 means ESPN says nobody owns him; None means we could not ask.
            rost_pct = (
                None if espn_data is None
                else espn_data.get(normalized_name, {}).get("rost_pct", 0)
            )
            team_abbrev = player["TEAM"]

            player_stats = season_totals(player)
            fpts = calculate_fantasy_points(player_stats)

            # Keep only the entry with highest GP for each player
            if player_id not in entries or current_gp > entries[player_id]["gp"]:
                # Ensure player exists in dimension table
                Player.upsert_player(player_id=player_id, name=player_name)

                entries[player_id] = {
                    "player_id": player_id,
                    "team_id": team_abbrev,
                    "as_of_date": game_date,
                    "season": season,
                    "gp": current_gp,
                    "fpts": fpts,
                    "min": player["MIN"],
                    "rost_pct": rost_pct,
                    "pipeline_run_id": ctx.run_id,
                    **player_stats,
                }

        # Data readiness check, against the night's game log. Not on a backfill:
        # the API has no as-of date, so its totals say nothing about that night.
        if not ctx.date_override:
            played, behind = self._players_behind(
                game_date, season, set(entries), api_gp, set(db_gp_map)
            )
            if behind:
                ctx.log.warning(
                    "season_stats_behind_game_log",
                    date=str(game_date),
                    played_count=len(played),
                    behind_count=len(behind),
                    behind_player_ids=sorted(behind)[:10],
                )
                raise DataNotReady(
                    f"NBA API season stats not yet updated for {game_date}: "
                    f"{len(behind)} of {len(played)} players with a game that night "
                    "show no new game played. Data not ready yet — will retry."
                )

        if entries:
            # Insert new records
            for entry_data in entries.values():
                PlayerSeasonStats.upsert_season_stats(
                    player_id=entry_data["player_id"],
                    as_of_date=entry_data["as_of_date"],
                    season=entry_data["season"],
                    stats={
                        "gp": entry_data["gp"],
                        "fpts": entry_data["fpts"],
                        "pts": entry_data["pts"],
                        "reb": entry_data["reb"],
                        "ast": entry_data["ast"],
                        "stl": entry_data["stl"],
                        "blk": entry_data["blk"],
                        "tov": entry_data["tov"],
                        "min": entry_data["min"],
                        "fgm": entry_data["fgm"],
                        "fga": entry_data["fga"],
                        "fg3m": entry_data["fg3m"],
                        "fg3a": entry_data["fg3a"],
                        "ftm": entry_data["ftm"],
                        "fta": entry_data["fta"],
                        "rost_pct": entry_data["rost_pct"],
                    },
                    team_id=entry_data["team_id"],
                    pipeline_run_id=ctx.run_id,
                )
                ctx.increment_records()

            ctx.log.info("records_inserted", count=len(entries))

        # The nightly batch only (it names its night; a backfill overrides the
        # date): see _follow_corrections. A player the feed lists twice is
        # judged on the row with more games, which made him an entry above.
        if ctx.nba_date and not ctx.date_override:
            self._follow_corrections(
                ctx,
                season,
                {
                    player_id: player
                    for player_id, player in unchanged.items()
                    if player_id not in entries
                },
            )
            self._settle_from_box_scores(ctx, season, game_date)

    def after_execute(self, ctx: PipelineContext) -> None:
        """Refresh the materialized rankings copy the public API reads.

        Runs on every successful execution, including one that found no new
        games: that is what re-syncs the copy after an earlier refresh failed.
        Never fails the pipeline — see pipelines/rankings_view.py.
        """
        try:
            refresh_rankings(ctx.log)
        except Exception as e:
            ctx.log.error("rankings_refresh_failed", error=str(e))
