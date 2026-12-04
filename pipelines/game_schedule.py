"""
Game Schedule Pipeline

Fetches NBA game schedule and results from NBA API.

The league game log is not only finished games. It lists a game while it is
being played, with the points so far and no winner, and in the minutes after
the buzzer it can still answer with a moment from the fourth quarter. The
post-game batch starts once the scoreboard calls every game final, so the
night's last game was often still that earlier moment here: stored as final at
104-107 when it ended 122-124 (LAC-MIN, 2026-12-02), and left that way until
the next night's run, because a run that succeeds is not repeated. Six games
in the ten nights to 2026-12-03.

So a game is stored as final only when the log itself has a winner and a loser
for it, and, on the night the run is for, only when its score is not behind
the one its live box score ended on (nba.live_game_score_snapshots). A game
held back is left as the schedule has it, the rest are written, and the run
ends as not ready: the next poll, 15 minutes on, reads the log again.

The box score is a second opinion with a time limit. Two hours after it went
final, a log still short of it is no longer taken for late: it is the later
word (points taken off once the live file had stopped moving), and holding it
would fail every poll until the night's window closed.
"""

from datetime import date, datetime, timedelta
from typing import Mapping, Optional

import pytz

from core.season import season_for_date
from core.settings import settings
from db.models.nba import Game, LiveGameScoreSnapshot
from pipelines.base import BasePipeline, DataNotReady
from pipelines.config import PipelineConfig, PipelineCategory
from pipelines.context import PipelineContext
from pipelines.extractors import NBAApiExtractor

# Why a game in the log was not stored as final (also the skip reasons counted).
IN_PLAY = "in_play_in_game_log"
TRAILS_FINAL = "behind_final_box_score"

# How long after a game's final box score a log that is behind it is held back.
# The log catches up within minutes, and the last game of a night still has
# more than this left of its post-game window.
BEHIND_FOR_AT_MOST = timedelta(hours=2)


def decided(outcomes: Mapping[str, Optional[str]]) -> bool:
    """Whether the log has a winner and a loser for a game: {team: WL}.

    A game being played is listed with no result on either row. A payload
    without the column at all says nothing either way and is taken as before.
    """
    if not outcomes or all(result == "" for result in outcomes.values()):
        return True
    return sorted(str(result or "").upper() for result in outcomes.values()) == ["L", "W"]


def trails(logged: Mapping[str, Optional[int]], final: Optional[Mapping[str, int]]) -> bool:
    """Whether a logged score is an earlier moment of the game than its final box score.

    Both are {team: points}. Earlier means no team has more than it ended with
    and one has fewer: points only go up. A log that is level or ahead is taken
    (a late scoring change the live file never got), and so is one for other
    teams than the box score's or a box score with no points, which settle
    nothing.
    """
    if not final or set(logged) != set(final) or not all(final.values()):
        return False
    points = {team: logged[team] or 0 for team in final}
    return all(points[t] <= final[t] for t in final) and any(points[t] < final[t] for t in final)


def final_scores(night: date, since: Optional[datetime] = None) -> dict[str, dict[str, int]]:
    """The score each of a night's games ended on in its live box score. Blocking DB.

    game id -> {team: points}, from the newest snapshot of the game taken once
    it was final. A game the live pipeline never saw final is absent, and so,
    given `since` (UTC, as the snapshots are stamped), is one whose newest
    final snapshot is older than that.
    """
    snapshots = (
        LiveGameScoreSnapshot
        .select(
            LiveGameScoreSnapshot.game_id,
            LiveGameScoreSnapshot.home_team,
            LiveGameScoreSnapshot.away_team,
            LiveGameScoreSnapshot.home_score,
            LiveGameScoreSnapshot.away_score,
            LiveGameScoreSnapshot.captured_at,
        )
        .where(
            (LiveGameScoreSnapshot.game_date == night)
            & (LiveGameScoreSnapshot.game_status == 3)
        )
        .order_by(LiveGameScoreSnapshot.game_id, LiveGameScoreSnapshot.captured_at.desc())
        .distinct(LiveGameScoreSnapshot.game_id)
    )
    return {
        s.game_id: {s.home_team: s.home_score or 0, s.away_team: s.away_score or 0}
        for s in snapshots
        if since is None or s.captured_at >= since
    }


class GameSchedulePipeline(BasePipeline):
    """
    Fetch game schedule and results, insert into games table.

    This pipeline:
    1. Fetches LeagueGameLog for the current season
    2. Processes each game record
    3. Inserts/updates the records of finished games with scores and status,
       holding back any game the log has not finished with (see the module
       docstring)

    The game log returns one row per team per game, so we need to
    deduplicate and combine home/away data.
    """

    config = PipelineConfig(
        name="game_schedule",
        display_name="Game Schedule",
        description="Fetches NBA game schedule and results",
        target_table="nba.games",
        category=PipelineCategory.POST_GAME,
        trigger_slug="game-schedule",
    )

    def __init__(self):
        super().__init__()
        self.nba_extractor = NBAApiExtractor()

    def execute(self, ctx: PipelineContext) -> None:
        """Execute the game schedule pipeline."""
        central_tz = pytz.timezone("US/Central")

        season = season_for_date(ctx.started_at.date())
        # The night this run is for: its games are the ones the log can still
        # be behind on, and the ones a later poll has to come back for.
        night = ctx.game_date()

        ctx.log.info("fetching_game_log", season=season)

        # Fetch game log from NBA API
        api_data = self.nba_extractor.get_league_game_log(season)

        if not api_data:
            ctx.log.info("no_games_found")
            return

        ctx.log.info("data_fetched", record_count=len(api_data))

        # Group games by GAME_ID (each game appears twice - once per team)
        games_by_id: dict[str, dict] = {}
        # game id -> {team: "W" / "L" / None}, and "" where the row has no such column.
        outcomes: dict[str, dict[str, Optional[str]]] = {}

        for record in api_data:
            game_id = record["GAME_ID"]
            team_abbrev = record["TEAM_ABBREVIATION"]
            matchup = record.get("MATCHUP", "")

            # Determine if this is home or away
            # Matchup format: "LAL vs. BOS" (home) or "LAL @ BOS" (away)
            is_home = " vs. " in matchup

            if game_id not in games_by_id:
                games_by_id[game_id] = {
                    "game_id": game_id,
                    "game_date": self._parse_date(record.get("GAME_DATE")),
                    "season": season,
                    # Only for a game the log has finished with: see the loop below.
                    "status": "final",
                }

            game = games_by_id[game_id]
            outcomes.setdefault(game_id, {})[team_abbrev] = record.get("WL", "")

            if is_home:
                game["home_team_id"] = team_abbrev
                game["home_score"] = record.get("PTS")
            else:
                game["away_team_id"] = team_abbrev
                game["away_score"] = record.get("PTS")

        ctx.log.info("games_processed", unique_games=len(games_by_id))

        finals = self._final_scores(ctx, night)
        waiting: dict[str, str] = {}

        # Insert/update games
        for game_data in games_by_id.values():
            # Only process if we have both teams
            if not game_data.get("home_team_id") or not game_data.get("away_team_id"):
                continue

            game_id = game_data["game_id"]
            on_the_night = game_data["game_date"] == night
            logged = {
                game_data["home_team_id"]: game_data.get("home_score"),
                game_data["away_team_id"]: game_data.get("away_score"),
            }
            held = None
            if not decided(outcomes[game_id]):
                held = IN_PLAY
            elif on_the_night and trails(logged, finals.get(game_id)):
                held = TRAILS_FINAL

            if held:
                ctx.increment_skipped(1, held)
                ctx.log.warning(
                    "game_not_final_in_game_log",
                    game_id=game_id,
                    game_date=str(game_data["game_date"]),
                    reason=held,
                    logged=logged,
                    final_box_score=finals.get(game_id),
                )
                if on_the_night:
                    waiting[game_id] = held
                continue

            Game.upsert_game(game_id, game_data)
            ctx.increment_records()

        ctx.log.info("processing_complete", records=ctx.records_processed)

        if waiting:
            # Everything else is stored. Failing the run is what brings the next
            # poll back for these: a success would be deduped for the night.
            raise DataNotReady(
                f"The league game log has not finished with {len(waiting)} of {night}'s "
                f"games ({', '.join(sorted(waiting))}): still in play there, or behind "
                "the final box score. Data not ready yet — will retry."
            )

    @staticmethod
    def _final_scores(ctx: PipelineContext, night: date) -> dict[str, dict[str, int]]:
        """The night's box scores a log can still be behind, or none when they cannot be read.

        The comparison is a second opinion on the log; without it the log's
        own word (a winner and a loser) still decides.
        """
        try:
            return final_scores(night, since=datetime.utcnow() - BEHIND_FOR_AT_MOST)
        except Exception as exc:
            ctx.log.warning("final_box_scores_unavailable", night=str(night), error=f"{type(exc).__name__}: {exc}")
            return {}

    def _parse_date(self, date_str: str | None):
        """Parse date string from NBA API."""
        if not date_str:
            return None

        try:
            # NBA API returns "OCT 22, 2024" or "2024-10-22" format
            if "," in date_str:
                return datetime.strptime(date_str, "%b %d, %Y").date()
            else:
                return datetime.strptime(date_str.split("T")[0], "%Y-%m-%d").date()
        except ValueError:
            return None
