"""
Valuation client — the projections editor's one call per board, and the
daily_rankings pipeline's (and the analyst's) one call per morning, both
answered by the features service's `fantasy` crate (step 3a of "Facts in
Python, processing in Rust"):

    POST {FEATURES_SERVER_ENDPOINT}/v1/boards/standard      {calendar, scoring, players}
    POST {FEATURES_SERVER_ENDPOINT}/v1/boards/daily         the morning's facts (`services.board_facts`)
    Authorization: Bearer <FEATURES_TOKEN>                  (the token the backend and cron-runner send it)

This platform reads the facts (the projection, this season's rows, the stored
live projection, each player's team, the calendar) and the service values them.
The editor sends the whole pool (a rank is a place among the players sent) and
gets back each player's rank in standard points and standard 9-cat.
`daily_boards` asks for the two standard boards as the Draft lab shows them
right now: every valued player's rank, value and games on each, with the day
they are for and whether it is the season; `pipelines.daily_rankings` stores
what comes back. Until the plan's step 7 the backend answered when the service
couldn't; that Python twin is deleted.

Never raises. The editor is still useful without ranks (the four lines are all
computed here), so every transport or protocol problem comes back as an
unavailable `Valuation` with the reason, and the page says so instead of
failing; the pipeline gets an unavailable `DailyBoards` the same way and fails
its run, so the next tick asks again. The token is never logged.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Optional, Sequence

import requests

from core.logging import get_logger
from core.settings import settings as default_settings
from services import board_facts

FEATURES_STANDARD_PATH = "/v1/boards/standard"
FEATURES_DAILY_PATH = "/v1/boards/daily"
CONNECT_TIMEOUT_SECONDS = 5.0
# The service values ~520 players in milliseconds; this is for a cold start.
READ_TIMEOUT_SECONDS = 20.0
# The daily boards are one board read and two valuations: a second or two, more on a cold start.
DAILY_READ_TIMEOUT_SECONDS = 45.0

_ERROR_EXCERPT_CHARS = 300


@dataclass(frozen=True)
class StandardRank:
    """One player's place in the standard league, both formats."""

    player_id: int
    points_rank: int
    points_value: float
    category_rank: int
    category_value: float


@dataclass(frozen=True)
class Valuation:
    """The features service's answer for one pool, or why there is none."""

    available: bool
    ranks: dict[int, StandardRank] = field(default_factory=dict)
    reason: Optional[str] = None
    league_size: Optional[int] = None
    rounds: Optional[int] = None
    playoff_weight: Optional[float] = None
    playoff_weeks: tuple[int, ...] = ()

    @classmethod
    def unavailable(cls, reason: str) -> "Valuation":
        return cls(available=False, reason=reason)

    @classmethod
    def from_payload(cls, data: Any) -> "Valuation":
        """Build from the envelope's `data`; anything malformed is unavailable."""
        try:
            ranks = {
                int(p["player_id"]): StandardRank(
                    player_id=int(p["player_id"]),
                    points_rank=int(p["points_rank"]),
                    points_value=float(p["points_value"]),
                    category_rank=int(p["category_rank"]),
                    category_value=float(p["category_value"]),
                )
                for p in data["players"]
            }
            return cls(
                available=True,
                ranks=ranks,
                league_size=int(data["league_size"]),
                rounds=int(data["rounds"]),
                playoff_weight=float(data["playoff_weight"]),
                playoff_weeks=tuple(int(w) for w in data.get("playoff_weeks") or ()),
            )
        except (KeyError, TypeError, ValueError):
            return cls.unavailable("malformed_response")


@dataclass(frozen=True)
class BoardPlace:
    """One player's place on one of the day's boards."""

    rank: int
    value: float
    score: float
    games: float

    @classmethod
    def from_payload(cls, data: Any) -> "BoardPlace":
        return cls(rank=int(data["rank"]), value=float(data["value"]), score=float(data["score"]),
                   games=float(data["games"]))


@dataclass(frozen=True)
class DailyRank:
    """One player on both boards, with what the board knew about him."""

    player_id: int
    line_source: Optional[str]
    season_gp: Optional[int]
    injury_status: Optional[str]
    points: BoardPlace
    categories: BoardPlace


@dataclass(frozen=True)
class DailyBoards:
    """The two standard boards for one day, or why there are none."""

    available: bool
    reason: Optional[str] = None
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
    def unavailable(cls, reason: str) -> "DailyBoards":
        return cls(available=False, reason=reason)

    @classmethod
    def from_features(cls, data: Any, facts: board_facts.DailyFacts) -> "DailyBoards":
        """Build from the features service's answer and the facts it was asked about: the
        injury flags and the newest box score are this platform's, stored beside each place."""
        try:
            players = tuple(
                DailyRank(
                    player_id=int(p["player_id"]),
                    line_source=p.get("line_source"),
                    season_gp=int(p["season_gp"]) if p.get("season_gp") is not None else None,
                    injury_status=facts.injuries.get(int(p["player_id"])),
                    points=BoardPlace.from_payload(p["points"]),
                    categories=BoardPlace.from_payload(p["categories"]),
                )
                for p in data["players"]
            )
            in_season = bool(data["in_season"])
            return cls(
                available=True,
                season=str(data["season"]),
                as_of=date.fromisoformat(data["as_of"]),
                in_season=in_season,
                model=str(data["model"]),
                season_as_of=facts.season_as_of if in_season else None,
                live_as_of=date.fromisoformat(data["live_as_of"]) if data.get("live_as_of") else None,
                players=players,
            )
        except (KeyError, TypeError, ValueError):
            return cls.unavailable("malformed_response")


def _excerpt(text: Optional[str], token: str = "") -> str:
    """The start of what a failure said, for the log, with the token cut out wherever it is quoted."""
    text = (text or "").strip()
    if token.strip():
        text = text.replace(token.strip(), "[token]")
    return text if len(text) <= _ERROR_EXCERPT_CHARS else text[: _ERROR_EXCERPT_CHARS - 1] + "…"


def _unsendable(token: str) -> bool:
    """A token no header can carry: one with a line break in it, or a character outside Latin-1.
    The libraries refuse such a header by quoting it, token and all, and not always with an
    error of their own, so it is refused here and never handed to them."""
    try:
        token.encode("latin-1")
    except UnicodeEncodeError:
        return True
    return "\r" in token or "\n" in token


def post_features(
    features_url: str, features_token: str, path: str, body: dict, timeout: float, correlation_id: Optional[str],
) -> tuple[Optional[dict], Optional[str], Optional[int], Optional[str]]:
    """POST one question to the features service: (answer, why there is none, status, an error
    excerpt). Never raises on a transport or protocol problem. The token is in no excerpt it
    answers with: one that can't go in a header is not sent (`features_token_malformed`), and it
    is cut out of whatever a failure quotes. The engine's client (`services.engine_client`) asks
    through it too."""
    if _unsendable(features_token):
        return None, "features_token_malformed", None, None
    headers = {"Authorization": f"Bearer {features_token}", "Accept": "application/json"}
    if correlation_id:
        headers["X-Correlation-ID"] = correlation_id
    try:
        response = requests.post(f"{features_url}{path}", json=body, headers=headers,
                                 timeout=(CONNECT_TIMEOUT_SECONDS, timeout))
    except requests.Timeout as exc:
        return None, "features_timeout", None, _excerpt(str(exc), features_token)
    except requests.RequestException as exc:
        return None, f"features_{type(exc).__name__}", None, _excerpt(str(exc), features_token)
    if response.status_code != 200:
        return (None, f"features_http_{response.status_code}", response.status_code,
                _excerpt(response.text, features_token))
    try:
        answer = response.json()
    except ValueError as exc:
        return None, "features_malformed_response", 200, _excerpt(str(exc), features_token)
    if not isinstance(answer, dict):
        return None, "features_malformed_response", 200, None
    return answer, None, 200, None


class ValuationClient:
    """Asks the features service to rank a pool. Disabled when it isn't configured."""

    def __init__(self, features_url: Optional[str], features_token: Optional[str], facts: Any = board_facts):
        self._features_url = (features_url or "").strip().rstrip("/")
        self._features_token = features_token or ""
        self._facts = facts
        self._log = get_logger("valuation_client")

    @property
    def enabled(self) -> bool:
        """Whether the features service can be asked: its address and the shared token are set."""
        return bool(self._features_url and self._features_token)

    def _features_post(self, path: str, body: dict, timeout: float,
                       correlation_id: Optional[str]) -> tuple[Optional[dict], Optional[str], Optional[int], Optional[str]]:
        """POST to the features service: (answer, why there is none, status, an error excerpt)."""
        return post_features(self._features_url, self._features_token, path, body, timeout, correlation_id)

    def _features_standard(self, players: Sequence[dict], correlation_id: Optional[str]) -> Valuation:
        started = time.monotonic()
        answer, reason, status_code, error = None, None, None, None
        try:
            body = self._facts.standard_request(list(players))
            answer, reason, status_code, error = self._features_post(
                FEATURES_STANDARD_PATH, body, READ_TIMEOUT_SECONDS, correlation_id)
        except Exception as exc:  # a client bug costs the page its ranks, not the page
            reason, error = f"features_{type(exc).__name__}", _excerpt(str(exc), self._features_token)
        valuation = Valuation.from_payload(answer) if answer is not None else Valuation.unavailable(reason or "")
        log = self._log.info if valuation.available else self._log.warning
        log(
            "features_standard_valuation",
            players=len(players),
            available=valuation.available,
            reason=valuation.reason,
            status_code=status_code,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            service_ms=answer.get("ms") if answer else None,
            error=error,
        )
        return valuation

    def standard(self, players: Sequence[dict], correlation_id: Optional[str] = None) -> Valuation:
        """Rank `players` (the request's `players` entries) in the standard league."""
        if not self.enabled:
            return Valuation.unavailable("features_not_configured")
        if not players:
            return Valuation(available=True)
        return self._features_standard(players, correlation_id)

    def _features_daily(self, correlation_id: Optional[str], shadow: bool) -> DailyBoards:
        started = time.monotonic()
        answer, reason, status_code, error, read_ms, facts = None, None, None, None, None, None
        try:
            facts = self._facts.read_daily(shadow=shadow)
            read_ms = int((time.monotonic() - started) * 1000)
            if facts is None:
                reason = "no_cv_projection"
            else:
                answer, reason, status_code, error = self._features_post(
                    FEATURES_DAILY_PATH, facts.request, DAILY_READ_TIMEOUT_SECONDS, correlation_id)
        except Exception as exc:  # a read or client bug fails the run with a reason, not a traceback
            reason, error = f"features_{type(exc).__name__}", _excerpt(str(exc), self._features_token)
        if answer is not None and facts is not None:
            boards = DailyBoards.from_features(answer, facts)
        else:
            boards = DailyBoards.unavailable(reason or "features_unavailable")
        log = self._log.info if boards.available else self._log.warning
        log(
            "features_daily_boards",
            shadow=shadow,
            available=boards.available,
            reason=boards.reason,
            players=len(boards.players),
            as_of=str(boards.as_of) if boards.as_of else None,
            in_season=boards.in_season,
            model=boards.model,
            live_as_of=str(boards.live_as_of) if boards.live_as_of else None,
            status_code=status_code,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            read_ms=read_ms,
            service_ms=answer.get("ms") if answer else None,
            error=error,
        )
        return boards

    def daily_boards(self, correlation_id: Optional[str] = None, shadow: bool = False) -> DailyBoards:
        """Today's two standard boards, as the Draft lab shows them right now.

        `shadow` asks for the same boards built on the projection that has the
        analyst's notes applied (`cv_live_shadow`): nobody is shown those, and
        `pipelines.analyst` stores them beside the day's own.
        """
        if not self.enabled:
            return DailyBoards.unavailable("features_not_configured")
        return self._features_daily(correlation_id, shadow)


def valuation_client_from_settings(settings: Any = default_settings) -> ValuationClient:
    """The client the editor and the pipelines use: FEATURES_SERVER_ENDPOINT + FEATURES_TOKEN."""
    features_token = getattr(settings, "features_token", None)
    return ValuationClient(
        features_url=getattr(settings, "features_server_endpoint", None),
        features_token=features_token.get_secret_value() if features_token else None,
    )
