"""
Baseball's facts, from ESPN's fantasy API to the rows of schema `mlb` (backend migration 0125).

Everything here is pure: ESPN's rows in, rows shaped like the tables out. What is ESPN's and what is not:

- **A game's day** is its own Eastern date, which is ESPN's scoring period by its date in every season since 2019.
- **Whether a game is over** ESPN doesn't say (`statsOfficial` is false of nearly every game of a season long finished). It is
  over when it has lines and began a good while ago. It wasn't played when nobody has a line a day after it, while other games
  of its day have theirs. A day without a line at all is one we haven't read, and its games stay as begun.
- **A line without a stat** is ESPN saying that he sat out his team's game.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

from cv_core.db.models.mlb.games import FINAL, OFF, ON, TO_COME
from cv_core.sports.mlb import MLB
from cv_core.transformers import normalize_name
from pipelines.transformers.lines import EASTERN, trimmed

Row = Mapping[str, Any]
#: ESPN's word on a player and a game of his team: whether he starts it, and his place in the batting order
Said = tuple[Optional[str], Optional[int]]

#: A game that began this long ago is over: the longest of a season is under six hours
OVER = timedelta(hours=6)
#: One that began this long ago and has nobody's line wasn't played
NEVER = timedelta(hours=24)

TEAMS: dict[int, str] = {team_id: code for team_id, code in MLB.pro_teams.items() if team_id}
#: ESPN's kinds of split: a season's projection, and what he did in one game
PROJECTED_SEASON, ONE_GAME = (1, 0), (0, 5)


def schedule(pro_teams: Iterable[Row]) -> dict[int, Row]:
    """The regular season's games in ESPN's words, by their ids: each is on both teams' lists."""
    return {int(game["id"]): game for team in pro_teams for games in (team.get("proGamesByScoringPeriod") or {}).values()
            for game in games if game.get("date") and game.get("homeProTeamId") in TEAMS and game.get("awayProTeamId") in TEAMS}


def _begins(game: Row) -> datetime:
    return datetime.fromtimestamp(game["date"] / 1000, timezone.utc)


def day_of(game: Row) -> date:
    return _begins(game).astimezone(EASTERN).date()


def games(of_espn: Mapping[int, Row], season: int, played: Collection[int], now: datetime) -> list[dict]:
    """The schedule as we keep it. `played`: the games somebody has a line of."""
    days_read = {day_of(of_espn[game_id]) for game_id in played if game_id in of_espn}
    return [{
        "id": game_id, "season": season, "scoring_period": int(game["scoringPeriodId"]), "day": day_of(game),
        "starts_at": None if game.get("startTimeTBD") else _begins(game),
        "home_team": TEAMS[game["homeProTeamId"]], "away_team": TEAMS[game["awayProTeamId"]],
        "status": _status(game, game_id in played, day_of(game) in days_read, now),
    } for game_id, game in of_espn.items()]


def _status(game: Row, played: bool, day_read: bool, now: datetime) -> int:
    since = now - _begins(game)
    if played:
        return FINAL if since >= OVER else ON
    if not game.get("validForLocking", True) or (since >= NEVER and day_read):
        return OFF
    # a game without an hour is sent with a made-up one, early on its day
    return ON if since >= (NEVER if game.get("startTimeTBD") else timedelta(0)) else TO_COME


def players(listed: Iterable[Row]) -> list[dict]:
    """Who ESPN lists, where he plays and how he is today."""
    out = []
    for player in listed:
        position, name = MLB.positions.get(player.get("defaultPositionId") or 0), (player.get("fullName") or "").strip()
        if position is None or not name:
            continue
        out.append({"id": int(player["id"]), "name": name, "name_normalized": normalize_name(name), "position": position,
                    "eligible_slots": sorted(player.get("eligibleSlots") or []), "team": TEAMS.get(player.get("proTeamId") or 0),
                    "injury_status": player.get("injuryStatus")})
    return out


def _splits(player: Row, season: int, kind: tuple[int, int]) -> Iterable[Row]:
    return (split for split in player.get("stats") or []
            if (split.get("statSourceId"), split.get("statSplitTypeId")) == kind and split.get("seasonId") == season)


def player_games(listed: Iterable[Row], season: int, of_espn: Mapping[int, Row]) -> list[dict]:
    """What each player did in each game ESPN sent of his team. An empty line: he had no part in it."""
    return [{"player_id": int(player["id"]), "game_id": int(split["externalId"]), "day": day_of(game),
             "team": TEAMS[split["proTeamId"]], "line": trimmed(MLB.espn_line(split.get("stats") or {}))}
            for player in listed for split in _splits(player, season, ONE_GAME)
            if (game := of_espn.get(int(split["externalId"]))) and split.get("proTeamId") in TEAMS]


def projections(listed: Iterable[Row], season: int) -> dict[int, dict]:
    """ESPN's projection of the rest of the season, of everybody it lists. Empty: it expects nothing of him."""
    return {int(player["id"]): next((trimmed(MLB.espn_line(split.get("stats") or {}))
                                     for split in _splits(player, season, PROJECTED_SEASON)), {}) for player in listed}


def starters(listed: Iterable[Row]) -> dict[int, dict[int, Said]]:
    """ESPN's word on who starts: of everybody it lists, by game. A player without one has nothing said of him."""
    return {int(player["id"]): {
        int(game_id): (said.get("starterStatus"), said.get("lineupOrder"))
        for game_id, said in (player.get("proGamePlayerDetail") or {}).items()
        if said.get("starterStatus") or said.get("lineupOrder")} for player in listed}
