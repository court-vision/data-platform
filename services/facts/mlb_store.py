"""
Baseball's facts into the tables of schema `mlb`. All of them are ESPN's, and one pipeline writes them (`pipelines/mlb_facts.py`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any

from cv_core.db.models.mlb import DraftMarket, Game, Player, PlayerGame, Projection, Starter
from cv_core.db.models.mlb.games import FINAL, OFF, ON, TO_COME
from db.base import db
from services.facts.transformers import mlb
from services.facts.upserts import take, upsert, upsert_listed

#: A season is 2,430 games, and the shortened one of 2020 was 900. An answer with fewer isn't the whole schedule, and going by
#: it would put off everything it leaves out
FEWEST_GAMES = 800


def store_listed(players: Sequence[Mapping[str, Any]]) -> int:
    return upsert_listed(Player, players, "name", "name_normalized", "position", "eligible_slots", "team", "injury_status")


def store_known(players: Sequence[Mapping[str, Any]]) -> int:
    """Who played in a past season: his name and position then, for one ESPN doesn't list any more. Today's team and how he
    is are not known from it."""
    return upsert(Player, [{**player, "team": None, "injury_status": None} for player in players], {})


def store_player_games(rows: Sequence[Mapping[str, Any]]) -> int:
    """What they did. A line that ESPN has emptied since is taken away: he had no part in the game after all."""
    written = upsert(PlayerGame, [row for row in rows if row["line"]], take("day", "team", "line"))
    empty = [(row["player_id"], row["game_id"]) for row in rows if not row["line"]]
    if not empty:
        return written
    return written + db.execute_sql("""
        DELETE FROM mlb.player_games p USING unnest(%s::bigint[], %s::bigint[]) AS k (player_id, game_id)
        WHERE (p.player_id, p.game_id) = (k.player_id, k.game_id)
    """, [list(part) for part in zip(*empty)]).rowcount


def played(season: int) -> set[int]:
    """The games of a season that somebody has a line of."""
    query = PlayerGame.select(PlayerGame.game_id).distinct().where(PlayerGame.day.between(date(season, 1, 1), date(season, 12, 31)))
    return {game_id for game_id, in query.tuples()}


def statuses(season: int) -> dict[int, int]:
    """How each game of a season stands."""
    return dict(Game.select(Game.id, Game.status).where(Game.season == season).tuples())


def store_games(games: Sequence[Mapping[str, Any]], season: int) -> int:
    """The schedule. A game that has gone from ESPN's before anybody played it is off."""
    written = upsert(Game, games, take("season", "scoring_period", "day", "starts_at", "home_team", "away_team", "status"))
    if len(games) < FEWEST_GAMES:
        return written
    return written + db.execute_sql("""
        UPDATE mlb.games SET status = %s, updated_at = now()
        WHERE season = %s AND status NOT IN (%s, %s) AND id <> ALL(%s::bigint[])
    """, (OFF, season, OFF, FINAL, [game["id"] for game in games])).rowcount


def store_starters(said: Mapping[int, Mapping[int, mlb.Said]], games: Sequence[Mapping[str, Any]], now: datetime) -> int:
    """A row where ESPN says something else than when it was last asked, of the games that aren't over. Once a game has begun,
    ESPN having nothing more to say of it takes nothing back. Nor does an answer without a word on any game, past ones
    included: that is one ESPN sent without them."""
    if not any(said.values()):
        return 0
    open_games = {game["id"]: game["status"] for game in games if game["status"] == TO_COME or (
        game["status"] == ON and game["starts_at"] and now - game["starts_at"] < mlb.OVER)}
    stands: dict[tuple[int, int], mlb.Said] = {
        (row.game_id, row.player_id): (row.status, row.lineup_order)
        for row in Starter.latest().where(Starter.game_id.in_(list(open_games)))}
    says = {(game_id, player_id): word for player_id, of_games in said.items() for game_id, word in of_games.items() if game_id in open_games}
    silent = {key: (None, None) for key in stands if key not in says and key[1] in said and open_games[key[0]] == TO_COME}
    rows = [{"game_id": game_id, "player_id": player_id, "said_at": now, "status": status, "lineup_order": order}
            for (game_id, player_id), (status, order) in (says | silent).items()
            if stands.get((game_id, player_id), (None, None)) != (status, order)]
    for start in range(0, len(rows), 1000):
        Starter.insert_many(rows[start:start + 1000]).execute()
    return len(rows)


def store_projections(lines: Mapping[int, Mapping[str, float]], day: date) -> int:
    """What ESPN expects of each player as of a day, of those it expects something else of than on the days before."""
    newest = (Projection.select(Projection.player_id, Projection.line).distinct(Projection.player_id)
              .where(Projection.day.between(date(day.year, 1, 1), day)).order_by(Projection.player_id, Projection.day.desc()))
    stands = dict(newest.tuples())
    if any(stands.values()) and not any(lines.values()):
        raise RuntimeError("ESPN sent no projection of anybody, which would empty all of them")
    return upsert(Projection, [{"player_id": player_id, "day": day, "line": line} for player_id, line in lines.items()
                               if line != stands.get(player_id, {})], take("line"))


def store_draft_market(market: Mapping[int, Mapping[str, Any]], day: date) -> int:
    """Whom ESPN says to draft as of a day, of those it says something else of than on the days before. An answer that ranks
    nobody is one it sent without its lists (a finished season's loses them), and changes nothing."""
    if not any(said["overall_rank"] for said in market.values()):
        return 0
    words = ("overall_rank", "auction_value", "roto_rank", "roto_auction_value", "adp")
    stands = {row.player_id: {word: getattr(row, word) for word in words} for row in DraftMarket.on(day)}
    nothing = dict.fromkeys(words)
    return upsert(DraftMarket, [{"player_id": player_id, "day": day, **said}
                                for player_id, said in ({player_id: nothing for player_id in stands} | dict(market)).items()
                                if said != stands.get(player_id, nothing)], take(*words))
