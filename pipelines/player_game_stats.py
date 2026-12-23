"""
Daily Player Stats Pipeline

Fetches yesterday's game stats from NBA API and ESPN ownership data,
then inserts into the nba schema tables.

Then it reads the season's log up to the night before, a few nights at a time,
and stores the lines the NBA has changed since they were written, or that the
table is missing (pipelines/game_log_corrections.py). The rolling averages are
built after this pipeline in the same batch, so they are built on the corrected
lines.
"""

from datetime import date, datetime, timedelta
from typing import Any, Mapping

from peewee import IntegrityError

from cv_core.season import season_for_date
from core.settings import settings
from db.base import db
from cv_core.db.models.nba import Player, PlayerGameStats
from cv_core.db.models.nba.games import FANTASY_SEASON_TYPES, Game
from pipelines.base import BasePipeline, DataNotReady
from pipelines.config import PipelineConfig, PipelineCategory
from pipelines.context import PipelineContext
from pipelines.extractors import ESPNExtractor, NBAApiExtractor
from pipelines.game_log_corrections import (
    READ_TIMEOUT,
    corrections,
    cup_finals_to_add,
    first_game_night,
    known_games,
    read_log_back,
    stored_lines,
)
from pipelines.game_logs import STAT_COLUMNS, box_score_stats
from pipelines.transformers import calculate_fantasy_points, normalize_name
from services.alert_service import AlertEvent, get_alert_service

# One alert per clashing ESPN id per day: the post-game job retries every
# 15 minutes until the night lands, and the clash stays until someone fixes it.
ESPN_ID_TAKEN_ALERT_DEDUPE = timedelta(hours=24)

# Why a run is partial when the night's lines are stored but the season's were
# not all brought up to date with the log (the failure reasons counted).
SEASON_LOG_UNAVAILABLE = "season_log_unavailable"
COMPARISON_FAILED = "season_log_comparison_failed"
CORRECTION_FAILED = "correction_failed"


def _expected_games(game_date) -> list[Game]:
    """The night's games this pipeline fetches: regular season and the Cup final.

    Play-in and playoff games are stored by game_history, from another call;
    expecting them here would hold a playoff night as not ready until morning.
    A game with no season type yet is expected, as every game was before.
    """
    return [
        game for game in Game.get_games_on_date(game_date)
        if game.season_type is None or game.season_type in FANTASY_SEASON_TYPES
    ]


def claim_espn_id(player: Player, espn_id: int, ctx: PipelineContext) -> bool:
    """Give a box score's player the ESPN id ESPN lists under his name.

    nba.players.espn_id is unique, and a row this box score never touches can
    already hold the id: a stale or duplicate row an earlier name match gave
    it. The write runs in a savepoint, so that clash costs this one player his
    ESPN id until someone settles which row is right, never the night's box
    scores (2026-11-17: Tacko Fall's id, held by another row, failed every
    post-game run from 05:30 UTC). The holder keeps the id: a name match never
    takes an id off another row. Returns whether the player holds the id now.
    """
    if player.espn_id == espn_id:
        return True
    try:
        with db.atomic():
            (
                Player.update(espn_id=espn_id, updated_at=datetime.utcnow())
                .where(Player.id == player.id)
                .execute()
            )
    except IntegrityError:
        holder = Player.get_or_none(Player.espn_id == espn_id)
        detail = {
            "player_id": player.id,
            "player_name": player.name,
            "espn_id": espn_id,
            "held_by_player_id": holder.id if holder else None,
            "held_by_name": holder.name if holder else None,
        }
        ctx.log.warning("espn_id_taken", **detail)
        get_alert_service().notify(AlertEvent(
            key=f"espn_id_taken:{espn_id}",
            severity="warning",
            title=f"ESPN id clash: {player.name}",
            body=(
                f"ESPN lists {player.name} (NBA id {player.id}) under ESPN id {espn_id}, "
                f"but another nba.players row holds it. His box score was stored without "
                f"the ESPN id; clear the wrong row's espn_id and the next run gives it to him."
            ),
            fields={"pipeline": ctx.pipeline_name, "run_id": str(ctx.run_id), **detail},
            dedupe=ESPN_ID_TAKEN_ALERT_DEDUPE,
        ))
        return False
    player.espn_id = espn_id
    return True


class PlayerGameStatsPipeline(BasePipeline):
    """
    Fetch yesterday's game stats from NBA API and insert into player_game_stats.

    This pipeline:
    1. Fetches ESPN player data for ESPN IDs
    2. Fetches NBA game logs for yesterday
    3. Calculates fantasy points for each player
    4. Upserts player dimension records
    5. Inserts game stats into nba.player_game_stats
    6. Stores the lines of earlier nights the NBA has corrected since
    """

    config = PipelineConfig(
        name="player_game_stats",
        display_name="Player Game Stats",
        description="Fetches yesterday's game stats from NBA API and ESPN ownership data",
        target_table="nba.player_game_stats",
        category=PipelineCategory.POST_GAME,
        trigger_slug="daily-player-stats",
    )

    def __init__(self):
        super().__init__()
        self.espn_extractor = ESPNExtractor()
        self.nba_extractor = NBAApiExtractor()

    def execute(self, ctx: PipelineContext) -> None:
        """Execute the daily player stats pipeline."""
        # The batch's game date: an explicit backfill date, else the date the
        # trigger endpoint gated on, else the 6 AM ET rule. See ctx.game_date().
        game_date = ctx.game_date()
        date_str = game_date.strftime("%m/%d/%Y")

        season = season_for_date(game_date)

        ctx.log.info("fetching_data", date=date_str, season=season)

        # Fetch ESPN player data for roster percentages
        espn_data = self.espn_extractor.get_player_data()
        ctx.log.info("espn_data_fetched", player_count=len(espn_data))

        # Fetch NBA game logs
        stats = self.nba_extractor.get_game_logs(date_str, season)

        if stats.empty:
            # Data readiness check: if games exist in the DB for this date but the
            # NBA API returned nothing, the player game log API hasn't updated yet.
            expected_games = _expected_games(game_date)
            if expected_games:
                raise DataNotReady(
                    f"NBA API returned no stats for {date_str} but "
                    f"{len(expected_games)} game(s) were expected. "
                    "Data not ready yet — will retry."
                )
            ctx.log.info("no_games_found", date=date_str)
            return

        ctx.log.info("nba_data_fetched", record_count=len(stats))

        # Data completeness check: compare unique games in API response vs nba.games table.
        # The NBA Stats API (PlayerGameLogs) may lag behind the live scoreboard,
        # so late West Coast games can be missing from the response even after
        # the scoreboard shows them as Final. If we detect missing games, raise
        # an error so the pipeline is marked as failed and can be retried.
        if "GAME_ID" in stats.columns:
            api_game_ids = set(stats["GAME_ID"].unique())
            expected_games = _expected_games(game_date)
            expected_game_ids = {g.game_id for g in expected_games}
            missing_games = expected_game_ids - api_game_ids
            if missing_games:
                ctx.log.warning(
                    "incomplete_game_data",
                    date=date_str,
                    expected_count=len(expected_game_ids),
                    received_count=len(api_game_ids),
                    missing_game_ids=list(missing_games),
                )
                raise DataNotReady(
                    f"NBA API returned stats for {len(api_game_ids)} of "
                    f"{len(expected_game_ids)} games on {date_str}. "
                    f"Missing: {missing_games}. Data not ready yet — will retry."
                )

        # Process each player. Every row is a game played, however little of
        # it: see box_score_stats.
        for _, row in stats.iterrows():
            self._store_line(ctx, row, game_date, espn_data)
            ctx.increment_records()

        self._correct_earlier_nights(ctx, season, game_date, espn_data)

    def _store_line(
        self,
        ctx: PipelineContext,
        row: Mapping[str, Any],
        game_date: date,
        espn_data: dict,
        kept: Mapping[str, int] | None = None,
    ) -> None:
        """Store one PlayerGameLogs row: the player, his ESPN id, and the line.

        `kept` is the stats the stored line holds at the box score's number and
        keeps (game_log_corrections.kept_from_box_score): the rest of the line
        is the log's, its fantasy points are of the line as stored, and its
        note says what the log has for each kept stat. Without `kept` the line
        is the log's throughout and is stored with no note, which is every
        night's own read and every backfill.
        """
        line = box_score_stats(row)
        line["game_log_says"] = {stat: line[stat] for stat in kept} if kept else None
        if kept:
            line.update(kept)
            line["fpts"] = calculate_fantasy_points({stat: line[stat] for stat in STAT_COLUMNS})

        player_id = int(row["PLAYER_ID"])
        player_name = row["PLAYER_NAME"]
        normalized_name = normalize_name(player_name)
        team_abbrev = row["TEAM_ABBREVIATION"]

        # Get ESPN data if available
        espn_info = espn_data.get(normalized_name)
        espn_id = espn_info["espn_id"] if espn_info else None

        # Upsert player dimension record. The ESPN id goes on separately:
        # an id another row holds must not fail the night (claim_espn_id).
        player = Player.upsert_player(player_id=player_id, name=player_name)
        if espn_id:
            claim_espn_id(player, espn_id, ctx)

        # Insert game stats
        PlayerGameStats.upsert_game_stats(
            player_id=player_id,
            game_date=game_date,
            stats=line,
            team_id=team_abbrev,
            pipeline_run_id=ctx.run_id,
            # The payload has carried this all along; storing it is what
            # lets readers stop inferring the fixture from (date, team).
            # An id nba.games has not caught up with is reconciled away by
            # the upsert rather than failing the row.
            game_id=row.get("GAME_ID"),
        )

    def _correct_earlier_nights(self, ctx: PipelineContext, season: str, night: date, espn_data: dict) -> None:
        """Bring the season's stored lines up to date with the log, up to the night before.

        The night's own lines are stored by now, and they are what the night
        is for: nothing here fails the run. Nights whose log cannot be read,
        or a line that cannot be written, make the run partial and are tried
        again by the next night's run, which starts from the newest night
        again. The nights that were read are compared whatever became of the
        rest.
        """
        through = night - timedelta(days=1)
        try:
            since = first_game_night(season, through)
            if since is None:
                # The season's first night: nothing before it to compare.
                ctx.log.info("season_game_log_compared", season=season, through=str(through), log_rows=0)
                return

            read = read_log_back(
                lambda start, end: self.nba_extractor.get_game_logs_between(season, start, end, timeout=READ_TIMEOUT),
                since,
                through,
                ctx.log,
            )
            if read.cut_short:
                ctx.log.warning(
                    "season_game_log_unavailable",
                    season=season,
                    since=str(since),
                    through=str(through),
                    read_back_to=str(read.reached) if read.reached else None,
                    requests=read.requests,
                    error=read.cut_short,
                )
                ctx.increment_failed(1, SEASON_LOG_UNAVAILABLE)
            if read.reached is not None:
                self._store_corrections(ctx, season, read.reached, through, read.rows, espn_data)
        except Exception as exc:
            # A fault in the comparison is ours to fix (so it goes to Sentry),
            # and still not a reason to run the night again.
            ctx.log.exception(
                "season_game_log_comparison_failed",
                season=season,
                through=str(through),
                error=f"{type(exc).__name__}: {exc}",
            )
            ctx.increment_failed(1, COMPARISON_FAILED)

    def _add_cup_finals(self, ctx: PipelineContext, rows: list[dict], through: date, known: set[str]) -> set[str]:
        """Give nba.games the Cup final the log has lines for and the schedule has not brought: the ids added.

        Before the lines are compared, so that a line of the final is stored
        with its game, and one stored without it is linked (see
        game_log_corrections on why only the final). A final the lines cannot
        make a game of, or the table refuses, is said and left for the next
        night: its lines are stored without a game meanwhile, as they were.
        """
        games, unreadable = cup_finals_to_add(rows, through, known)
        added: set[str] = set()
        for game in games:
            detail = {
                "game_id": game["game_id"],
                "game_date": str(game["game_date"]),
                "home_team": game["home_team"],
                "away_team": game["away_team"],
                "home_score": game["home_score"],
                "away_score": game["away_score"],
            }
            try:
                with db.atomic():
                    Game.upsert_game(game["game_id"], {
                        "game_date": game["game_date"],
                        "season": game["season"],
                        "home_team_id": game["home_team"],
                        "away_team_id": game["away_team"],
                        "home_score": game["home_score"],
                        "away_score": game["away_score"],
                        "status": "final",
                    })
            except Exception as exc:
                ctx.log.warning("cup_final_not_added", error=f"{type(exc).__name__}: {exc}", **detail)
                ctx.increment_failed(1, CORRECTION_FAILED)
                continue
            added.add(game["game_id"])
            ctx.log.info("cup_final_added_from_game_log", **detail)
        if unreadable:
            ctx.log.warning("cup_final_unreadable_in_game_log", game_ids=unreadable)
        return added

    def _store_corrections(
        self, ctx: PipelineContext, season: str, since: date, through: date, rows: list[dict], espn_data: dict
    ) -> None:
        """Store the log's lines for `since`..`through` that the table has differently or not at all, and say which."""
        games = known_games(season)
        games |= self._add_cup_finals(ctx, rows, through, games)
        found, not_in_log = corrections(rows, stored_lines(since, through), through, games)

        for correction in found:
            detail = {
                "player_id": correction.player_id,
                "player": correction.row.get("PLAYER_NAME"),
                "game_id": correction.game_id,
                "game_date": str(correction.game_date),
            }
            try:
                # A savepoint: one line the table refuses (a team it does not
                # have) costs that line, not the ones after it.
                with db.atomic():
                    self._store_line(ctx, correction.row, correction.game_date, espn_data, correction.kept)
            except Exception as exc:
                ctx.log.warning("game_line_correction_failed", error=f"{type(exc).__name__}: {exc}", **detail)
                ctx.increment_failed(1, CORRECTION_FAILED)
                continue
            ctx.increment_records()
            if correction.missing:
                ctx.log.info("game_line_added", **detail)
            else:
                ctx.log.info(
                    "game_line_corrected",
                    changed={col: f"{was} -> {now}" for col, (was, now) in correction.changed.items()},
                    **detail,
                )

        if not_in_log:
            # Kept: an appearance the NBA has taken back is someone's to look at, not to delete unseen.
            ctx.log.warning(
                "stored_lines_not_in_game_log",
                count=len(not_in_log),
                lines=[
                    {"player_id": line["player"], "game_id": line["game"], "game_date": str(line["game_date"])}
                    for line in not_in_log[:20]
                ],
            )
        ctx.log.info(
            "season_game_log_compared",
            season=season,
            since=str(since),
            through=str(through),
            log_rows=len(rows),
            corrected=sum(1 for c in found if not c.missing),
            added=sum(1 for c in found if c.missing),
            not_in_log=len(not_in_log),
        )
