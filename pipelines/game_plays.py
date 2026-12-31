"""
Game Plays Pipeline: the night's plays once more, and any the season is missing.

While a game is on its plays are read every few seconds (gofer asks POST
/v1/internal/live-plays for the games in play). The NBA goes on correcting a game
after that, so each final is read again when its night is over and after the next two
nights with games, which also makes up for a read that failed.

The same run fills in what is missing: a finished game of this season that has no
plays, or whose plays stop short of the end (the live reads failed, or it was played
before the plays were kept). The NBA keeps a finished game's file, so a gap closes the
next night by itself.

Games are read one at a time with a pause after each, and the run ends once the NBA has
turned it away a few times in a row. The same server has the live box scores, and it
refuses whoever asks too much: the first run read a season at eight files a second, was
refused halfway, and got 207 of 438 games not at all (2026-12-23).

Timing: POST_GAME, after `game_schedule`, which marks the night's games final, and not
before 2 AM Central: the NBA has had longer to correct the night, and the batch that
stores the game logs, whose end the pricing engine waits for, is not held up by a
season to fill in.

Counters: a game read is a processed record, whether or not anything in it was new. One
that could not be is a failed record, and is tried again the next night. The run itself
fails only when that is every game, and the batch then retries it: that is the NBA
turning this service away, not one game's file. Games left for the next night, for want
of time or because the NBA refused, are not counted.
"""

import time
from datetime import date
from datetime import time as dt_time

from cv_core.season import season_for_date
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from services.facts import game_plays

# How long a run goes on starting reads. The rest of a season to fill in waits for the next night.
FILL_SECONDS = 240.0

# The pause after each read, and how many refusals in a row end the run.
PAUSE_SECONDS = 0.75
REFUSALS = 3


class PlaysSourceDown(RuntimeError):
    """The NBA's play-by-play could not be read."""


class GamePlaysPipeline(BasePipeline):
    """Reads each of the night's finals again, and any game of the season with plays missing."""

    config = PipelineConfig(
        name="game_plays",
        display_name="Game Plays",
        description="Every play of the night's games with the NBA's corrections, and any game of the season missing its plays",
        # A row a game, dated, so the dashboard can tell a night without plays; the plays hang off it
        target_table="nba.game_play_feeds",
        category=PipelineCategory.POST_GAME,
        trigger_slug="game-plays",
        depends_on=("game_schedule",),
        earliest_run_time_cst=dt_time(2, 0),
    )

    def execute(self, ctx: PipelineContext) -> None:
        night = ctx.game_date()
        games = game_plays.games_to_settle(night, season_for_date(night))
        nights: dict[str, date] = dict(games)
        have = game_plays.stored_copies(nights)
        started, tried, changed, refused, why = time.monotonic(), 0, 0, 0, ""

        for game_id, day in nights.items():
            if refused == REFUSALS or time.monotonic() - started > FILL_SECONDS:
                ctx.log.info("game_plays_left", left=len(nights) - tried, refused=refused == REFUSALS)
                break
            if tried:
                time.sleep(PAUSE_SECONDS)  # noqa: TID251 paces the NBA
            found = game_plays.start_reads([game_id], have)[0].result()
            tried += 1
            try:
                if isinstance(found, game_plays.Unread):
                    refused = refused + 1 if found.refused else 0
                    raise PlaysSourceDown(found.why)
                refused = 0
                changed += found.file is not None and game_plays.keep(game_id, day, found.file) is not None
            except Exception as exc:
                why = f"{type(exc).__name__}: {str(exc)[:200]}"
                ctx.log.warning("game_plays_game_failed", game_id=game_id, why=why)
                ctx.increment_failed(1, "unread" if isinstance(exc, PlaysSourceDown) else "not_kept")
            else:
                ctx.increment_records()

        ctx.log.info("game_plays_complete", games=len(nights), tried=tried, changed=changed,
                     seconds=round(time.monotonic() - started, 1))
        if tried and ctx.records_failed == tried:
            raise PlaysSourceDown(f"none of {tried} games' plays could be read ({why})")
