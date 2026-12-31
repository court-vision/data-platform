"""
Which NBA games are coming, and how each one stands: what gofer's clock times its reads by.

The clock decides when a game is read (gofer's internal/jobs). It asks for the list when it starts and once a
day, reads each game from a little before its own start, and lets go of one that is stored. So the list gives
starts and nothing about reading, and each read's answer says how the games stand after it.

The games are those of nba.games. A day with none there is looked up in the NBA's schedule file, which has the
preseason too: its games are never in the table (pipelines/game_start_times.py) but are read live all the same.
That is one file per list, on the days around a day without games.

Blocking: the tables, and `planned` may read the file.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone

from core.eastern import at_et
from core.settings import settings
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.live_game_score_snapshots import LiveGameScoreSnapshot
from cv_core.logging import get_logger
from cv_core.nba_calendar import nba_date_et
from pipelines.live_game_stats import stored_final_games
from schemas.live_stats import GameStands, LiveGame, LiveGames
from services.steps.night_state import night_state
from sources import nba_cdn

log = get_logger("live_games")

# How far ahead the list goes. It is asked for every day, so a missed day costs nothing
AHEAD = timedelta(hours=48)
# When a game starts whose time the league hasn't set, which the schedule file writes as midnight
TIME_UNSET = time(12, 0)

_WORDS: dict[int, GameStands] = {1: "ahead", 2: "on", 3: "final"}      # a snapshot's status


@dataclass(frozen=True)
class Standing:
    """How some games stand, and whether that is all of the night."""

    games: dict[str, GameStands]
    over: bool
    """every one of them is stored for good, and no line of the night is still live"""

    @property
    def begun(self) -> bool:
        return any(stands != "ahead" for stands in self.games.values())


@dataclass(frozen=True)
class Asked:
    """The games one read was asked for, held against tonight's."""

    night: date
    starts: dict[str, datetime | None]
    """every game of tonight and any other that was asked for, with its start as stored"""
    read: list[str]
    """those to read now: asked for, tonight's, and not stored for good"""
    tonight: frozenset[str]
    """tonight's games"""
    scheduled: bool
    """nba.games has games for tonight: a flow runs it once it is over"""


# ------------------------------- the list ------------------------------- #


def coming(now: datetime) -> LiveGames:
    """Tonight's games and those of the next two days, by their starts."""
    night = nba_date_et(now)
    starts = planned([night + timedelta(days=ahead) for ahead in range(3)])
    tonight = [game_id for game_id, (day, _) in starts.items() if day == night]
    standing = stand(night, tonight)
    has_slate = Game.select().where(Game.game_date == night).exists()
    return LiveGames(
        games=sorted(
            (LiveGame(game_id=game_id, starts_at=at, stands=standing.games.get(game_id, "ahead"))
             for game_id, (day, at) in starts.items() if day == night or at <= now + AHEAD),
            key=lambda game: (game.starts_at, game.game_id)),
        night=night_state(night, standing.over) if has_slate and standing.begun else None,
    )


def planned(days: Collection[date]) -> dict[str, tuple[date, datetime]]:
    """Each game of these days, with its day and its start."""
    found = {game.game_id: (game.game_date, _start(game.game_date, game.start_time_et))
             for game in Game.select().where(Game.game_date.in_(list(days)))}
    without = set(days) - {day for day, _ in found.values()}
    return {**_from_the_file(without), **found} if without else found


def first_start(day: date) -> datetime | None:
    """When the first game that nba.games has for a day begins, or None when it has none."""
    return min((_start(day, at) for (at,) in Game.select(Game.start_time_et).where(Game.game_date == day).tuples()), default=None)


def _start(day: date, at: time | None) -> datetime:
    return at_et(day, TIME_UNSET if at in (None, time(0)) else at).astimezone(timezone.utc)


def _from_the_file(days: set[date]) -> dict[str, tuple[date, datetime]]:
    """The games of these days in the NBA's schedule file, or in the copy of it that ships with the service."""
    season = settings.nba_season
    try:
        try:
            file = nba_cdn.fetch_league_schedule(season)
        except Exception as e:
            log.warning("live_games_schedule_unread", error=f"{type(e).__name__}: {e}"[:300])
            file = nba_cdn.load_static_schedule(season)
    except Exception as e:      # no copy of this season's either: between two seasons
        log.warning("live_games_no_schedule", season=season, error=f"{type(e).__name__}: {e}"[:300])
        return {}
    out = {}
    for entry in file["leagueSchedule"]["gameDates"]:
        for game in entry["games"]:
            tip = nba_cdn.tip_et(game)
            # A cup or playoff place without its teams isn't a game yet
            teams = [(game.get(side) or {}).get("teamTricode") for side in ("homeTeam", "awayTeam")]
            if tip is not None and tip.date() in days and all(teams):
                out[game["gameId"]] = (tip.date(), _start(tip.date(), tip.time()))
    return out


# ------------------------------- where they stand ------------------------------- #


def stand(night: date, game_ids: Iterable[str]) -> Standing:
    """How these games of a night stand, by what is stored of them."""
    ids = set(game_ids)
    latest = LiveGameScoreSnapshot.latest_by_game(ids)
    games: dict[str, GameStands] = {
        game_id: _WORDS[latest[game_id].game_status] if game_id in latest else "ahead" for game_id in ids}
    if "final" not in games.values():
        return Standing(games, over=False)      # the query below reads every snapshot of the night
    try:
        stored = stored_final_games(night)
    except Exception as e:      # leaving a stored game alone is a saving, never a reason not to read a live one
        log.warning("live_stats_stored_final_check_failed", error=f"{type(e).__name__}: {e}"[:300])
        return Standing(games, over=False)
    over = stored.holds(ids)
    if not over and ids <= stored.settled:
        # A line of the night is still live, of a game that is no longer in it (one moved to another day halfway). Only a
        # read closes it, half an hour after it was written, so none of the games is let go of before that.
        return Standing(games, over=False)
    return Standing(
        {game_id: "stored" if game_id in stored.settled else stands for game_id, stands in games.items()}, over)


# ------------------------------- one read ------------------------------- #


def held_to_tonight(now: datetime, game_ids: Iterable[str]) -> Asked:
    """Which of these games there is something to read of now.

    A game of a day to come (it was moved) isn't read, and its new start goes back in the answer; one of a day
    gone by is left out of it. A game nba.games doesn't have is taken for tonight's (the preseason), unless
    there is a snapshot of it from an earlier night.
    """
    night, asked = nba_date_et(now), list(dict.fromkeys(game_ids))
    starts: dict[str, datetime | None] = {game.game_id: _start(game.game_date, game.start_time_et) for game in Game.get_games_on_date(night)}
    tonight, scheduled = set(starts), bool(starts)
    others = [game_id for game_id in asked if game_id not in tonight]
    if others:
        elsewhere = {game.game_id: game for game in Game.select().where(Game.game_id.in_(others))}
        gone = {game_id for (game_id,) in LiveGameScoreSnapshot.select(LiveGameScoreSnapshot.game_id).where(
            LiveGameScoreSnapshot.game_id.in_(others) & (LiveGameScoreSnapshot.game_date < night)
        ).distinct().tuples()}
        for game_id in others:
            game = elsewhere.get(game_id)
            if game is not None and game.game_date > night:
                starts[game_id] = _start(game.game_date, game.start_time_et)
            elif game is None and game_id not in gone:
                starts[game_id] = None
                tonight.add(game_id)
    stored = stand(night, tonight).games
    read = [game_id for game_id in asked if game_id in tonight and stored[game_id] != "stored"]
    return Asked(night, starts, read, frozenset(tonight), scheduled)


def due(now: datetime, lead: timedelta = timedelta(minutes=30)) -> list[str]:
    """Tonight's games that have begun or are about to, for a call that names none: one made by hand, and a
    clock from before it named them."""
    return [game_id for game_id, (_, at) in planned([nba_date_et(now)]).items() if at - lead <= now]
