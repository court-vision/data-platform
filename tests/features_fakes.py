"""
The features service in this repository's tests: every fake of it answers through here.

What the service takes and answers is its contract (`typestry.features`). A fake written by hand
drifts from it, and a test then proves that this platform reads something nobody sends. So a fake
is a real client with the service itself replaced (`StandIn`): what it is asked is checked against
the message its route takes, and what it answers goes back as bytes that the client reads the way
it reads the service's. A test that needs what a client hands on, and no client, takes it from an
answer read the same way (`answered`).
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any, Optional, Sequence

from pydantic import TypeAdapter
from typestry import Route, features

from services.facts.board_facts import DailyFacts
from services.clients.engine_client import EngineClient
from services.clients.features_client import NoAnswer
from services.clients.valuation_client import DailyBoards, Valuation


def answered(route: Route[Any, Any], answer: Any) -> Any:
    """`answer` as this platform would read it off the wire. One the service could not send raises."""
    return route.read(json.dumps(answer))


class StandIn(EngineClient):
    """An engine client whose service is `answer`, written by a subclass."""

    def __init__(self):
        super().__init__("http://engine.test", "standin-token")
        # every question asked, as (path, body)
        self.asked: list[tuple[str, dict]] = []
        # a reason: the service is away, and every question comes back unanswered with it
        self.down: Optional[str] = None

    def answer(self, route: Route[Any, Any], body: dict) -> dict:
        raise NotImplementedError

    def _send(self, route: Route[Any, Any], body: Any, timeout: float, correlation_id: Optional[str],
              query: Any = None) -> bytes:
        # as the wire carries it: a body JSON can't hold fails here, as it would on the way out
        sent = json.dumps(body)
        TypeAdapter(route.takes).validate_json(sent, strict=True)
        self.asked.append((route.path, json.loads(sent)))
        if self.down:
            raise NoAnswer(self.down, error="the stand-in engine is down")
        return json.dumps(self.answer(route, json.loads(sent))).encode()


def ranked(points: Sequence[int], categories: Optional[Sequence[int]] = None) -> Valuation:
    """The standard league's ranks with the players in this order (points, then nine categories)."""
    categories = categories or points
    return Valuation.from_answer(answered(features.BOARDS_STANDARD, {
        "league_size": 12, "rounds": 13, "playoff_weight": 2.0, "playoff_weeks": [20, 21, 22, 23], "ms": 1.0,
        "players": [
            {"player_id": pid, "points_rank": points.index(pid) + 1, "points_value": 30.0, "points_season": 2100.0,
             "category_rank": categories.index(pid) + 1, "category_value": 28.0, "category_score": 1.3, "games": 70.0}
            for pid in points
        ],
    }))


def ranked_by_minutes(players: Sequence[features.StandardIn]) -> Valuation:
    """A valuation where more minutes is a better rank, in both formats."""
    return ranked([p["player_id"] for p in sorted(players, key=lambda p: -p["line"]["min"])])


def place(rank: int, value: float, score: float, games: float) -> dict:
    return {"rank": rank, "value": value, "score": score, "games": games}


def day_boards(players: Sequence[dict], *, season: str, as_of: date, model: str, in_season: bool = True,
               live_as_of: Optional[date] = None, season_as_of: Optional[date] = None,
               injuries: Optional[dict[int, str]] = None) -> DailyBoards:
    """A day's two boards over `players` (the answer's rows, whose team no test needs to give)."""
    answer = answered(features.BOARDS_DAILY, {
        "season": season, "as_of": as_of.isoformat(), "in_season": in_season, "model": model,
        "live_as_of": live_as_of.isoformat() if live_as_of else None, "prior_games": 10, "league_size": 12,
        "rounds": 13, "playoff_weight": 2.0, "playoff_weeks": [20, 21, 22, 23], "ms": 1.0,
        "counts": {"pool": len(players), "live": len(players), "blended": 0, "season_only": 0},
        "players": [{"team": None, **player} for player in players],
    })
    facts = DailyFacts(request={}, season=season, in_season=in_season, season_as_of=season_as_of,
                       injuries=injuries or {})
    return DailyBoards.from_answer(answer, facts)
