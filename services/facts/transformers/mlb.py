"""
Baseball's facts, from ESPN's fantasy API to the rows of schema `mlb` (backend migration 0125).

Everything here is pure: ESPN's rows in, rows shaped like the tables out. What is ESPN's and what is not:

- **A game's day** is its own Eastern date, which is ESPN's scoring period by its date in every season since 2019.
- **A line without a stat** is ESPN saying that he sat out his team's game.
- **Whether a game is over** ESPN doesn't say (`statsOfficial` is false of nearly every game of a season long finished). It is
  over when somebody has a line of it and it began a good while ago. It wasn't played when ESPN, a day after it, says of both
  teams that everybody sat out. A game that it says nothing of any more, because we missed some days, stays as it was: that
  nobody has a line of it here is no sign that nobody played.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Iterable, Mapping
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

from cv_core.db.models.mlb.games import FINAL, OFF, ON, TO_COME
from cv_core.sports.mlb import MLB
from cv_core.transformers import normalize_name
from services.facts.transformers.lines import EASTERN, trimmed

Row = Mapping[str, Any]
#: ESPN's word on a player and a game of his team: whether he starts it, and his place in the batting order
Said = tuple[Optional[str], Optional[int]]

#: A game that began this long ago is over: the longest of a season is under six hours
OVER = timedelta(hours=6)
#: One that began this long ago and that everybody sat out wasn't played
NEVER = timedelta(hours=24)
#: That many empty lines are both teams'. An unplayed game has some 200, and a player who has moved on brings a few of his old
#: team's games
EVERYBODY = 100

TEAMS: dict[int, str] = {team_id: code for team_id, code in MLB.pro_teams.items() if team_id}
#: ESPN's kinds of split: a season's projection, and what he did in one game
PROJECTED_SEASON, ONE_GAME = (1, 0), (0, 5)
#: ESPN's average pick of somebody no draft of its leagues has taken: as if he had gone last, 260th. One that hardly any has
#: taken is just under it
UNDRAFTED = 260


def schedule(pro_teams: Iterable[Row]) -> dict[int, Row]:
    """The regular season's games in ESPN's words, by their ids: each is on both teams' lists."""
    return {int(game["id"]): game for team in pro_teams for games in (team.get("proGamesByScoringPeriod") or {}).values()
            for game in games if game.get("date") and game.get("homeProTeamId") in TEAMS and game.get("awayProTeamId") in TEAMS}


def _begins(game: Row) -> datetime:
    return datetime.fromtimestamp(game["date"] / 1000, timezone.utc)


def day_of(game: Row) -> date:
    return _begins(game).astimezone(EASTERN).date()


def sat_out(rows: Iterable[Row]) -> Counter[int]:
    """How many players sat out each game, by the lines ESPN sent (`player_games`)."""
    return Counter(row["game_id"] for row in rows if not row["line"])


def games(of_espn: Mapping[int, Row], season: int, now: datetime, stood: Mapping[int, int], played: Collection[int],
          sat_out: Mapping[int, int]) -> list[dict]:
    """The schedule as we keep it. `stood`: the statuses we have. `played`: the games somebody has a line of. `sat_out`: how
    many have an empty one, in what ESPN just said."""
    return [{
        "id": game_id, "season": season, "scoring_period": int(game["scoringPeriodId"]), "day": day_of(game),
        "starts_at": None if game.get("startTimeTBD") else _begins(game),
        "home_team": TEAMS[game["homeProTeamId"]], "away_team": TEAMS[game["awayProTeamId"]],
        "status": _status(game, now, stood.get(game_id), game_id in played, sat_out.get(game_id, 0) >= EVERYBODY),
    } for game_id, game in of_espn.items()]


def _status(game: Row, now: datetime, stood: Optional[int], played: bool, all_sat_out: bool) -> int:
    since = now - _begins(game)
    if game.get("startTimeTBD"):
        since -= timedelta(hours=24)        # it is sent with a made-up hour, early on its day: by the next one it has begun
    if played:
        return FINAL if since >= OVER else ON
    if not game.get("validForLocking", True):
        return OFF
    if since < timedelta(0):
        return TO_COME
    return OFF if stood == OFF or (all_sat_out and since >= NEVER) else ON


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


def draft_market(listed: Iterable[Row]) -> dict[int, dict]:
    """Whom ESPN says to draft, in points leagues (its STANDARD) and in category leagues (ROTO), and when its drafts take him:
    of everybody it lists."""
    return {int(player["id"]): _draft_word(player) for player in listed}


def _draft_word(player: Row) -> dict:
    ranks, adp = player.get("draftRanksByRankType") or {}, (player.get("ownership") or {}).get("averageDraftPosition")
    points, categories = ranks.get("STANDARD") or {}, ranks.get("ROTO") or {}
    return {"overall_rank": points.get("rank"), "auction_value": points.get("auctionValue"),
            "roto_rank": categories.get("rank"), "roto_auction_value": categories.get("auctionValue"),
            "adp": round(adp, 1) if adp and adp < UNDRAFTED else None}


def starters(listed: Iterable[Row]) -> dict[int, dict[int, Said]]:
    """ESPN's word on who starts: of everybody it lists, by game. A player without one has nothing said of him."""
    return {int(player["id"]): {
        int(game_id): (said.get("starterStatus"), said.get("lineupOrder"))
        for game_id, said in (player.get("proGamePlayerDetail") or {}).items()
        if said.get("starterStatus") or said.get("lineupOrder")} for player in listed}
