"""
Valuation client — the projections editor's one call per board, and the
daily_rankings pipeline's (and the analyst's) one call per morning, both
answered by the features service's `fantasy` crate (step 3a of "Facts in
Python, processing in Rust"). What each takes and answers is in the contract
(`typestry.features`: `BOARDS_STANDARD`, `BOARDS_DAILY`), and they are asked
through `services.clients.features_client`.

This platform reads the facts (the projection, this season's rows, the stored
live projection, each player's team, the calendar: `services.facts.board_facts`) and
the service values them. The editor sends the whole pool (a rank is a place
among the players sent) and gets back each player's rank in standard points and
standard 9-cat. `daily_boards` asks for the two standard boards as the Draft lab
shows them right now: every valued player's rank, value and games on each, with
the day they are for and whether it is the season; `pipelines.daily_rankings`
stores what comes back. Until the plan's step 7 the backend answered when the
service couldn't; that Python twin is deleted.

Never raises. The editor is still useful without ranks (the four lines are all
computed here), so every transport or protocol problem comes back as an
unavailable `Valuation` with the reason, and the page says so instead of
failing; the pipeline gets an unavailable `DailyBoards` the same way and fails
its run, so the next tick asks again.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field, replace
from datetime import date
from typing import Any, Optional, Protocol, Sequence

from typestry import features

from core.settings import settings as default_settings
from services.facts import board_facts
from services.clients.features_client import NOT_CONFIGURED, Call, FeaturesClient, Outcome

# The service values ~520 players in milliseconds; this is for a cold start.
READ_TIMEOUT_SECONDS = 20.0
# The daily boards are one board read and two valuations: a second or two, more on a cold start.
DAILY_READ_TIMEOUT_SECONDS = 45.0


@dataclass(frozen=True)
class Valuation(Outcome):
    """The features service's answer for one pool."""

    ranks: dict[int, features.StandardRank] = field(default_factory=dict)
    league_size: Optional[int] = None
    rounds: Optional[int] = None
    playoff_weight: Optional[float] = None
    playoff_weeks: tuple[int, ...] = ()

    @classmethod
    def from_answer(cls, answer: features.StandardAnswer) -> "Valuation":
        return cls(
            available=True,
            ranks={player["player_id"]: player for player in answer["players"]},
            league_size=answer["league_size"],
            rounds=answer["rounds"],
            playoff_weight=answer["playoff_weight"],
            playoff_weeks=tuple(answer["playoff_weeks"]),
        )


@dataclass(frozen=True)
class DailyRank:
    """One player on both boards, with what the board knew about him."""

    player_id: int
    line_source: Optional[str]
    season_gp: Optional[int]
    injury_status: Optional[str]
    points: features.BoardPlace
    categories: features.BoardPlace


@dataclass(frozen=True)
class DailyBoards(Outcome):
    """The two standard boards for one day."""

    season: str = ""
    as_of: Optional[date] = None            # the fantasy day the boards are for
    in_season: bool = False
    model: Optional[str] = None
    season_as_of: Optional[date] = None     # the newest box score the lines read
    # The morning of the live projection the boards were built on (the first
    # link of the same trigger writes it); None when they are the blend's
    live_as_of: Optional[date] = None
    players: tuple[DailyRank, ...] = ()

    @classmethod
    def from_answer(cls, answer: features.DailyAnswer, facts: board_facts.DailyFacts) -> "DailyBoards":
        """The service's answer with the facts it was asked about: the injury flags and the
        newest box score are this platform's, stored beside each place."""
        live_as_of = answer["live_as_of"]
        return cls(
            available=True,
            season=answer["season"],
            as_of=date.fromisoformat(answer["as_of"]),
            in_season=answer["in_season"],
            model=answer["model"],
            season_as_of=facts.season_as_of if answer["in_season"] else None,
            live_as_of=date.fromisoformat(live_as_of) if live_as_of else None,
            players=tuple(
                DailyRank(
                    player_id=player["player_id"], line_source=player["line_source"], season_gp=player["season_gp"],
                    injury_status=facts.injuries.get(player["player_id"]),
                    points=player["points"], categories=player["categories"],
                )
                for player in answer["players"]
            ),
        )


class Facts(Protocol):
    """What the boards are valued on: `services.facts.board_facts`, or a test's own."""

    def read_daily(self, shadow: bool = False) -> Optional[board_facts.DailyFacts]: ...

    def standard_request(self, players: list[features.StandardIn]) -> features.StandardRequest: ...


class ValuationClient(FeaturesClient):
    """Asks the features service to rank a pool. Disabled when it isn't configured."""

    log_name = "valuation_client"

    def __init__(self, features_url: Optional[str], features_token: Optional[str], facts: Facts = board_facts):
        super().__init__(features_url, features_token)
        self._facts = facts

    def standard(self, players: Sequence[features.StandardIn], correlation_id: Optional[str] = None) -> Valuation:
        """Rank `players` (the request's `players` entries) in the standard league."""
        if not self.enabled:
            return Valuation.unavailable(NOT_CONFIGURED)
        if not players:
            return Valuation(available=True)
        valuation, call = self._put(
            Valuation, features.BOARDS_STANDARD, lambda: self._facts.standard_request(list(players)),
            Valuation.from_answer, READ_TIMEOUT_SECONDS, correlation_id,
        )
        self._tell("features_standard_valuation", valuation, call, players=len(players),
                   service_ms=call.answer["ms"] if call.answer else None)
        return valuation

    def daily_boards(self, correlation_id: Optional[str] = None, shadow: bool = False) -> DailyBoards:
        """Today's two standard boards, as the Draft lab shows them right now.

        `shadow` asks for the same boards built on the projection that has the
        analyst's notes applied (`cv_live_shadow`): nobody is shown those, and
        `pipelines.analyst` stores them beside the day's own.
        """
        if not self.enabled:
            return DailyBoards.unavailable(NOT_CONFIGURED)
        started = time.monotonic()
        facts, reason, error = None, "no_cv_projection", None
        try:
            facts = self._facts.read_daily(shadow=shadow)
        except Exception as exc:  # a read that fails, fails the run with a reason, not a traceback
            reason, error = f"features_{type(exc).__name__}", self._excerpt(str(exc))
        read_ms = int((time.monotonic() - started) * 1000)
        if facts is None:
            boards, call = DailyBoards.unavailable(reason), Call(None, None, 0, error)
        else:
            boards, call = self._put(
                DailyBoards, features.BOARDS_DAILY, lambda: facts.request,
                lambda answer: DailyBoards.from_answer(answer, facts), DAILY_READ_TIMEOUT_SECONDS, correlation_id,
            )
        self._tell(
            "features_daily_boards", boards, replace(call, elapsed_ms=read_ms + call.elapsed_ms),
            shadow=shadow,
            players=len(boards.players),
            as_of=str(boards.as_of) if boards.as_of else None,
            in_season=boards.in_season,
            model=boards.model,
            live_as_of=str(boards.live_as_of) if boards.live_as_of else None,
            read_ms=read_ms,
            service_ms=call.answer["ms"] if call.answer else None,
        )
        return boards


def valuation_client_from_settings(settings: Any = default_settings) -> ValuationClient:
    """The client the editor and the pipelines use."""
    return ValuationClient.from_settings(settings)
