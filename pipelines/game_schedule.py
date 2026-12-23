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
ends as not ready: the next poll, 15 minutes on, reads the log again. A night
whose box scores cannot be read at all is held the same way: without the
comparison a poll cannot tell a finished log from a late one.

The box score is a second opinion with a time limit. Two hours after it went
final, a log still short of it is no longer taken for late: it is the later
word (points taken off once the live file had stopped moving), and holding it
would fail every poll until the night's window closed.
"""

from datetime import date, datetime, timedelta
from typing import Mapping, Optional

import pytz

from cv_core.season import season_for_date
from core.settings import settings
from db.base import db
from cv_core.db.models.nba import Game
from pipelines.base import BasePipeline, DataNotReady
from pipelines.config import PipelineConfig, PipelineCategory
from pipelines.context import PipelineContext
from pipelines.extractors import NBAApiExtractor

# Why a game in the log was not stored as final (also the skip reasons counted).
IN_PLAY = "in_play_in_game_log"
TRAILS_FINAL = "behind_final_box_score"
BOX_SCORES_UNREAD = "final_box_scores_unavailable"

# How long after a game's final box score a log that is behind it is held back.
# The log catches up within minutes, and the last game of a night still has
# more than this left of its post-game window.
BEHIND_FOR_AT_MOST = timedelta(hours=2)


def decided(outcomes: Mapping[str, Optional[str]]) -> bool:
    """Whether the log has a winner and a loser for a game: {team: WL}.

    A game being played is listed with no result on either row, whether the
    log spells that null or "". Only a payload without the column at all
    (no outcomes) says nothing either way, and is taken as before.
    """
    if not outcomes:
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


# A night's games as their live box scores ended: the newest final snapshot of
# each, and when it went final. That is the first final snapshot after the last
# one in play, the rule the live pipeline settles a game by (went_final in
# STORED_FINAL_GAMES_SQL): the live file is read again for some minutes after
# the buzzer, so the newest final snapshot is later than the final itself, and a
# game whose newest snapshot is back in play has not gone final at all.
FINAL_SCORES_SQL = """
    WITH snaps AS (
        SELECT game_id, game_status, captured_at, home_team, away_team, home_score, away_score
        FROM nba.live_game_score_snapshots
        WHERE game_date = %(night)s
    ),
    last_in_play AS (
        SELECT game_id, MAX(captured_at) FILTER (WHERE game_status <> 3) AS at
        FROM snaps
        GROUP BY game_id
    ),
    went_final AS (
        SELECT s.game_id, MIN(s.captured_at) AS final_at
        FROM snaps s
        JOIN last_in_play p ON p.game_id = s.game_id
        WHERE s.game_status = 3
          AND (p.at IS NULL OR s.captured_at > p.at)
        GROUP BY s.game_id
    )
    SELECT DISTINCT ON (s.game_id)
           s.game_id, s.home_team, s.away_team, s.home_score, s.away_score, f.final_at
    FROM snaps s
    JOIN went_final f ON f.game_id = s.game_id
    WHERE s.game_status = 3
    ORDER BY s.game_id, s.captured_at DESC
"""


def final_scores(night: date, since: Optional[datetime] = None) -> dict[str, dict[str, int]]:
    """The score each of a night's games ended on in its live box score. Blocking DB.

    game id -> {team: points}, from the newest snapshot of the game taken once
    it was final. A game the live pipeline never saw final is absent, and so,
    given `since` (UTC, as the snapshots are stamped), is one that went final
    before that.
    """
    rows = db.execute_sql(FINAL_SCORES_SQL, {"night": night}).fetchall()
    return {
        game_id: {home_team: home_score or 0, away_team: away_score or 0}
        for game_id, home_team, away_team, home_score, away_score, final_at in rows
        if since is None or final_at >= since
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
        # game id -> {team: "W" / "L" / None}. A row without the column adds
        # nothing, so a payload that never had it leaves a game with no outcomes.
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
            if "WL" in record:
                outcomes.setdefault(game_id, {})[team_abbrev] = record["WL"]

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
            final = finals.get(game_id) if finals is not None else None
            held = None
            if not decided(outcomes.get(game_id, {})):
                held = IN_PLAY
            elif on_the_night and finals is None:
                held = BOX_SCORES_UNREAD
            elif on_the_night and trails(logged, final):
                held = TRAILS_FINAL

            if held:
                ctx.increment_skipped(1, held)
                ctx.log.warning(
                    "game_not_final_in_game_log",
                    game_id=game_id,
                    game_date=str(game_data["game_date"]),
                    reason=held,
                    logged=logged,
                    final_box_score=final,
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
                f"games ({', '.join(sorted(waiting))}): still in play there, behind the "
                "final box score, or with no box score read to hold it against. "
                "Data not ready yet — will retry."
            )

    @staticmethod
    def _final_scores(ctx: PipelineContext, night: date) -> Optional[dict[str, dict[str, int]]]:
        """The night's box scores a log can still be behind, or None when they cannot be read.

        None is not "no box scores": a game the live pipeline never saw end has
        nothing to be held against and the log's own word decides, but a read
        that failed says nothing about the night, and its games wait for a
        poll that can make the comparison.
        """
        try:
            return final_scores(night, since=datetime.utcnow() - BEHIND_FOR_AT_MOST)
        except Exception as exc:
            ctx.log.warning("final_box_scores_unavailable", night=str(night), error=f"{type(exc).__name__}: {exc}")
            return None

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
