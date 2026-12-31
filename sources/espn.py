"""
ESPN Extractor

Fetches data from ESPN Fantasy Basketball API.
"""

import json
from dataclasses import dataclass
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Any, Mapping, Optional, Sequence

import httpx  # noqa: TID251 ESPN's client
import requests  # noqa: TID251 ESPN's client

from core.settings import settings
from cv_core.espn_vocab import find_espn_team
from cv_core.logging import get_logger
from cv_core.resilience import (
    with_retry,
    espn_api_circuit,
    ClientError,
    NetworkError,
    RateLimitError,
    ServerError,
)
from sources.base import BaseExtractor
from services.facts.transformers import normalize_name
from cv_core.schedule_service import get_espn_matchup_dates
from services.facts.transformers.category_scores import espn_category_scores, espn_scoring_format


ESPN_FANTASY_ENDPOINT = (
    "https://lm-api-reads.fantasy.espn.com/apis/v3/games/fba/seasons/{}/segments/0/leagues/{}"
)


# How long a connection stays open for the next question: a league that somebody has open is asked about every ten
# seconds. The backend keeps its own as long (its services/providers/http.py)
KEPT_FOR = 60.0


def leagues_client(transport: Optional[httpx.BaseTransport] = None) -> httpx.Client:
    """The client every question about a league goes through, from any thread. A connection of its own for each took
    longer than ESPN's answer that nothing has changed. It keeps no cookie that ESPN sets: the next question may be
    asked with somebody else's sign-in."""
    return httpx.Client(
        transport=transport, timeout=settings.http_timeout, follow_redirects=True,
        cookies=CookieJar(DefaultCookiePolicy(allowed_domains=[])),
        limits=httpx.Limits(max_connections=None, max_keepalive_connections=None, keepalive_expiry=KEPT_FOR))


_leagues = leagues_client()
log = get_logger("espn")


def _asked(url: str, **how: Any) -> httpx.Response:
    """ESPN's answer to a question about a league. The connections that are kept open end now and then, all at one moment. The
    looks that were about to use them then failed together, which the circuit took for an ESPN that is down: nothing was
    asked for a minute, about five times a day. So one that ended is asked again at once, over a new one."""
    try:
        return _leagues.get(url, **how)
    except httpx.TimeoutException:
        raise
    except httpx.RequestError as ended:
        log.info("espn_connection_ended", error=repr(ended))
        return _leagues.get(url, **how)


class ProviderAuthError(ClientError):
    """ESPN answered 401/403: the cookies are wrong or expired for this league."""


@dataclass(frozen=True)
class LeagueAnswer:
    """What ESPN said when asked for a league."""

    payload: Optional[dict]     # None: it is as it was when `etag` was given out
    etag: Optional[str]         # its fingerprint, to ask with next time


def _int_or_none(value) -> int | None:
    """An ESPN id as an int, or None when it is absent or not a number."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _slot_ids(slots) -> list[int] | None:
    """`eligibleSlots` as a list of ints; None when absent or unusable."""
    if not isinstance(slots, (list, tuple)):
        return None
    ids = [i for i in (_int_or_none(s) for s in slots) if i is not None]
    return ids or None


def parse_draft_market_players(players: list[dict], projected_split_id: str) -> list[dict]:
    """Pure parse of kona_player_info entries into draft-market rows.

    Keeps the fields the preseason-market pipeline writes: both editorial ranks
    and auction values (draftRanksByRankType.STANDARD, the points-league board,
    and .ROTO, the category-league one — genuinely different opinions, not a
    rescaling: mean |delta| of 28 places over ESPN's own top 150), the crowd
    averages from real ESPN drafts (ownership.averageDraftPosition /
    auctionValueAverage), the
    position fields the draft room counts caps and eligibility from
    (defaultPositionId / eligibleSlots / injuryStatus), and the projected stat
    split for `projected_split_id` (e.g. "102027") when ESPN has published it.
    Entries without an id and name are dropped.

    The two position id spaces are kept in their native form and never mixed:
    `defaultPositionId` is 1-based (1=PG ... 5=C, the space
    rosterSettings.positionLimits is keyed by) while `eligibleSlots` are 0-based
    lineup-slot ids (0=PG ... 4=C, 5=G, 6=F, 11=UT).
    """
    rows: list[dict] = []
    for player in players:
        if not player or player.get("id") is None or not player.get("fullName"):
            continue
        ranks = player.get("draftRanksByRankType") or {}
        standard = ranks.get("STANDARD") or {}
        roto = ranks.get("ROTO") or {}
        ownership = player.get("ownership") or {}
        projected = next(
            (s for s in player.get("stats", []) if s.get("id") == projected_split_id), None
        )
        rows.append({
            "espn_id": player["id"],
            "name": player["fullName"],
            "normalized_name": normalize_name(player["fullName"]),
            "overall_rank": standard.get("rank"),
            "auction_value": standard.get("auctionValue"),
            "roto_rank": roto.get("rank"),
            "roto_auction_value": roto.get("auctionValue"),
            "adp": ownership.get("averageDraftPosition"),
            "auction_value_avg": ownership.get("auctionValueAverage"),
            "default_position_id": _int_or_none(player.get("defaultPositionId")),
            "eligible_slot_ids": _slot_ids(player.get("eligibleSlots")),
            "injury_status": player.get("injuryStatus"),
            "projected_total": projected.get("appliedTotal") if projected else None,
            "projected_avg": projected.get("appliedAverage") if projected else None,
            # Stat 42 is games played. ESPN projects it directly, and it is the
            # only projected-games figure a category league's payload carries:
            # the applied total/average are points-scoring fields, empty there.
            "projected_games": (projected.get("stats") or {}).get("42") if projected else None,
            "projected_stats": (projected.get("averageStats") or None) if projected else None,
        })
    return rows


def rank_type_provenance(players: list[dict]) -> dict[str, int]:
    """Count every distinct (rank_type, published, rankSourceId) triple in the payload.

    Provenance only: we treat STANDARD as ESPN's published points board and
    ROTO as the category board, on the strength of the sub-fields ESPN attaches
    to each rank entry (`published`, `rankSourceId`) — which nothing else reads.
    No captured real payload exists, so if either sub-field ever changes shape
    (or a new rank type appears) we want to see it in the run log.
    """
    counts: dict[str, int] = {}
    for player in players:
        ranks = (player or {}).get("draftRanksByRankType") or {}
        for rank_type, entry in ranks.items():
            entry = entry or {}
            key = (
                f"{rank_type} published={entry.get('published')} "
                f"source={entry.get('rankSourceId')}"
            )
            counts[key] = counts.get(key, 0) + 1
    return counts


class ESPNExtractor(BaseExtractor):
    """
    Extractor for ESPN Fantasy Basketball API.

    Provides methods to fetch:
    - Player data with ESPN IDs and ownership percentages
    - Matchup data for fantasy teams
    """

    def __init__(self):
        super().__init__("espn")

    def extract(self, **kwargs: Any) -> Any:
        """Not used directly - use specific methods below."""
        raise NotImplementedError("Use get_player_data or get_matchup_data")

    @with_retry(
        max_attempts=settings.retry_max_attempts,
        base_delay=settings.retry_base_delay,
        max_delay=settings.retry_max_delay,
    )
    @espn_api_circuit
    def get_player_data(
        self,
        year: Optional[int] = None,
        league_id: Optional[int] = None,
    ) -> dict[str, dict]:
        """
        Fetch all ESPN player data including ESPN ID and roster percentage.

        Uses a high limit to capture all NBA players ESPN tracks, ensuring
        comprehensive espn_id coverage in the players table.

        Args:
            year: ESPN season year (defaults to settings.espn_year)
            league_id: ESPN league ID (defaults to settings.espn_league_id)

        Returns:
            Dict mapping normalized player name to {"espn_id": int, "rost_pct": float}
        """
        year = year or settings.espn_year
        league_id = league_id or settings.espn_league_id

        params = {"view": "kona_player_info", "scoringPeriodId": 0}
        endpoint = ESPN_FANTASY_ENDPOINT.format(year, league_id)
        filters = {
            "players": {
                "filterSlotIds": {"value": []},
                "limit": 1500,
                "sortPercOwned": {"sortPriority": 1, "sortAsc": False},
                "sortDraftRanks": {
                    "sortPriority": 2,
                    "sortAsc": True,
                    "value": "STANDARD",
                },
            }
        }
        headers = {"x-fantasy-filter": json.dumps(filters)}

        self.log.debug("request_start", endpoint=endpoint)

        try:
            response = requests.get(
                endpoint,
                params=params,
                headers=headers,
                timeout=settings.http_timeout,
            )

            if response.status_code == 429:
                retry_after = int(response.headers.get("Retry-After", 60))
                raise RateLimitError("ESPN rate limited", retry_after=retry_after)

            if response.status_code >= 500:
                raise ServerError("ESPN server error", status_code=response.status_code)

            response.raise_for_status()
            data = response.json()

        except requests.exceptions.Timeout:
            raise NetworkError("ESPN request timed out")
        except requests.exceptions.ConnectionError:
            raise NetworkError("ESPN connection failed")

        players = data.get("players", [])
        players = [x.get("player", x) for x in players]

        cleaned_data = {}
        for player in players:
            if player and "fullName" in player:
                normalized = normalize_name(player["fullName"])
                cleaned_data[normalized] = {
                    "espn_id": player["id"],
                    "rost_pct": player.get("ownership", {}).get("percentOwned", 0),
                    "injured": player.get("injured", False),
                    "injury_status": player.get("injuryStatus"),  # "ACTIVE", "OUT", "DAY_TO_DAY", "DOUBTFUL", "SUSPENSION", etc.
                }

        self.log.info("request_complete", player_count=len(cleaned_data))
        return cleaned_data

    @with_retry(
        max_attempts=settings.retry_max_attempts,
        base_delay=settings.retry_base_delay,
        max_delay=settings.retry_max_delay,
    )
    @espn_api_circuit
    def get_draft_market_data(
        self,
        year: Optional[int] = None,
        league_id: Optional[int] = None,
    ) -> Optional[list[dict]]:
        """
        Fetch the draft-market view of the player pool: editorial draft ranks
        and auction values, real-draft crowd averages (ADP, average auction
        price), and projected stat splits once ESPN publishes them.

        Unauthenticated public-league read, sorted by draft rank, no ownership
        band filter (top-of-draft players are the point).

        Args:
            year: ESPN season year (defaults to settings.espn_year)
            league_id: ESPN league ID (defaults to settings.espn_league_id)

        Returns:
            List of row dicts (see parse_draft_market_players), or None when
            ESPN returns 404 — the league has not rolled to `year` yet.
        """
        year = year or settings.espn_year
        league_id = league_id or settings.espn_league_id

        params = {"view": "kona_player_info", "scoringPeriodId": 0}
        endpoint = ESPN_FANTASY_ENDPOINT.format(year, league_id)
        filters = {
            "players": {
                "filterSlotIds": {"value": []},
                "limit": 1500,
                "sortDraftRanks": {
                    "sortPriority": 1,
                    "sortAsc": True,
                    "value": "STANDARD",
                },
                "sortPercOwned": {"sortPriority": 2, "sortAsc": False},
            }
        }
        headers = {"x-fantasy-filter": json.dumps(filters)}

        self.log.debug("request_start", endpoint=endpoint)

        try:
            response = requests.get(
                endpoint,
                params=params,
                headers=headers,
                timeout=settings.http_timeout,
            )

            if response.status_code == 404:
                # League not rolled to `year` yet — a state, not an error.
                self.log.warning("espn_league_not_found", year=year, league_id=league_id)
                return None

            if response.status_code == 429:
                retry_after = int(response.headers.get("Retry-After", 60))
                raise RateLimitError("ESPN rate limited", retry_after=retry_after)

            if response.status_code >= 500:
                raise ServerError("ESPN server error", status_code=response.status_code)

            response.raise_for_status()
            data = response.json()

        except requests.exceptions.Timeout:
            raise NetworkError("ESPN request timed out")
        except requests.exceptions.ConnectionError:
            raise NetworkError("ESPN connection failed")

        players = [x.get("player", x) for x in data.get("players", [])]
        self.log.info(
            "draft_rank_types_seen", counts=rank_type_provenance(players), players=len(players)
        )
        rows = parse_draft_market_players(players, projected_split_id=f"10{year}")

        self.log.info("request_complete", player_count=len(rows))
        return rows

    def get_matchup_data(
        self,
        league_id: int,
        team_name: str,
        espn_s2: str,
        swid: str,
        year: int,
        matchup_period: int,
        espn_team_id: Optional[int] = None,
    ) -> Optional[dict]:
        """
        Fetch matchup data from ESPN API for a specific team.

        The team is found by `espn_team_id` when the backend has learned it, then
        by name, then as the one team `swid` owns: a user can rename a team on
        ESPN, and the stored name lags until the backend next reads the team.

        Args:
            league_id: ESPN league ID
            team_name: Name of the team to find
            espn_s2: ESPN S2 cookie for authentication
            swid: ESPN SWID cookie for authentication
            year: Season year
            matchup_period: Matchup period number

        Returns:
            Dict with team_name, current_score, opponent_team_name, opponent_current_score
            or None if not found
        """
        params = {"view": ["mTeam", "mMatchup", "mSchedule", "mSettings"]}
        cookies = {"espn_s2": espn_s2, "SWID": swid}
        endpoint = ESPN_FANTASY_ENDPOINT.format(year, league_id)

        try:
            response = requests.get(
                endpoint,
                params=params,
                cookies=cookies,
                timeout=settings.http_timeout,
            )
            response.raise_for_status()
            data = response.json()
        except Exception as e:
            self.log.warning("matchup_error", error=str(e), team=team_name)
            return None

        # Extract ESPN's current matchup/scoring period.
        # During playoffs, ESPN's currentMatchupPeriod stays on the 2-week playoff
        # matchup ID even when our local schedule has rolled into the next week.
        # Using ESPN's value here prevents the extractor from searching the wrong
        # matchupPeriodId in the schedule array (which would return None).
        status = data.get("status", {})
        scoring_period_id = status.get("latestScoringPeriod")
        current_matchup_period = status.get("currentMatchupPeriod", matchup_period)

        # Determine the actual start date of this matchup period so the pipeline
        # can compute the correct day_of_matchup index for 2-week playoff rounds.
        # matchupPeriods maps each matchup period to its WEEKLY scoring period(s),
        # e.g. {"20": [20, 21]} for a 2-week playoff spanning scoring periods 20-21.
        # latestScoringPeriod is a DAY index (1 = opening night) — never mix it
        # into the weekly ids; schedule_service uses it only as a safety net to
        # pick the calendar week containing that day if ESPN's numbering diverges.
        league_settings = data.get("settings", {})
        matchup_period_map = league_settings.get("scheduleSettings", {}).get("matchupPeriods", {})
        matchup_dates = get_espn_matchup_dates(
            matchup_period_map, current_matchup_period, scoring_period_id
        )
        matchup_start = matchup_dates[0] if matchup_dates else None

        if current_matchup_period != matchup_period:
            self.log.info(
                "matchup_period_remapped",
                local_period=matchup_period,
                espn_period=current_matchup_period,
                team=team_name,
            )

        # Find our team
        teams = data.get("teams", [])
        our_team = find_espn_team(teams, team_name=team_name, espn_team_id=espn_team_id, swid=swid)
        our_team_id = our_team.get("id") if our_team else None
        our_team_name = our_team.get("name") if our_team else None

        if not our_team_id:
            self.log.warning("team_not_found", team=team_name)
            return None

        # Find current matchup using ESPN's authoritative matchup period
        schedule = data.get("schedule", [])
        for matchup in schedule:
            if matchup.get("matchupPeriodId") == current_matchup_period:
                home_data = matchup.get("home", {})
                away_data = matchup.get("away", {})
                home_id = home_data.get("teamId")
                away_id = away_data.get("teamId")

                if home_id == our_team_id:
                    opponent_id = away_id
                    our_side, opp_side = home_data, away_data
                elif away_id == our_team_id:
                    opponent_id = home_id
                    our_side, opp_side = away_data, home_data
                else:
                    continue
                our_score = our_side.get("totalPoints", 0)
                opponent_score = opp_side.get("totalPoints", 0)

                # Category leagues: snapshot per-category totals; scores become categories won/lost
                category_scores = None
                if espn_scoring_format(league_settings) == "categories":
                    category_scores = espn_category_scores(our_side, opp_side)
                    if category_scores is not None:
                        our_score = category_scores["wins"]
                        opponent_score = category_scores["losses"]

                # Find opponent name
                opponent_name = "Unknown"
                for team in teams:
                    if team.get("id") == opponent_id:
                        opponent_name = team.get("name", "Unknown")
                        break

                return {
                    "team_name": our_team_name,
                    "current_score": our_score,
                    "opponent_team_name": opponent_name,
                    "opponent_current_score": opponent_score,
                    "matchup_period": current_matchup_period,
                    "matchup_start": matchup_start,
                    "scoring_period_id": scoring_period_id,
                    "scoring_period_source": "provider" if scoring_period_id else "unknown",
                    "category_scores": category_scores,
                }

        return None

    @espn_api_circuit
    def ask_league_once(
        self,
        league_id: int,
        espn_s2: str,
        swid: str,
        year: int,
        views: Sequence[str],
        scoring_period_id: Optional[int] = None,
        *,
        etag: Optional[str] = None,
        headers: Optional[Mapping[str, str]] = None,
    ) -> LeagueAnswer:
        """
        One raw league read (`?view=...`), optionally for a specific ESPN day, and
        optionally only if it has changed since the read that gave `etag`.

        `scoring_period_id` asks for the league as of that day: with `mRoster`
        ESPN answers with every team's roster AS OF day N — membership and
        slots — and echoes N as the top-level `scoringPeriodId` while
        `status.latestScoringPeriod` stays today's. It answers 200 for any N,
        so the caller bounds it.

        401/403 raise `ProviderAuthError` (not retried, does not count against
        the circuit) so a caller holding several users' cookies can try the
        next pair. Public leagues read with empty cookies.

        Whatever else keeps ESPN from answering is a `ClientError` (a league that is
        gone) or a `RetryableError`, never an error of the HTTP library. `ask_league`
        asks again after the latter.
        """
        params: dict[str, Any] = {"view": list(views)}
        if scoring_period_id is not None:
            params["scoringPeriodId"] = int(scoring_period_id)
        sign_in = {"Cookie": f"espn_s2={espn_s2 or ''}; SWID={swid or ''}"}

        try:
            response = _asked(
                ESPN_FANTASY_ENDPOINT.format(year, league_id),
                params=params,
                headers={**(headers or {}), **sign_in, **({"If-None-Match": etag} if etag else {})},
            )
        except httpx.TimeoutException:
            raise NetworkError("ESPN request timed out")
        except httpx.RequestError as exc:
            raise NetworkError(f"ESPN connection failed ({type(exc).__name__})")

        if etag and response.status_code == 304:
            return LeagueAnswer(payload=None, etag=etag)
        if response.status_code in (401, 403):
            raise ProviderAuthError("ESPN refused the credentials", status_code=response.status_code)
        if response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", 60))
            raise RateLimitError("ESPN rate limited", retry_after=retry_after)
        if response.status_code >= 500:
            raise ServerError("ESPN server error", status_code=response.status_code)
        if response.status_code != 200:
            raise ClientError(f"ESPN answered {response.status_code}", status_code=response.status_code)
        try:
            return LeagueAnswer(payload=response.json(), etag=response.headers.get("ETag"))
        except ValueError:
            raise ServerError("ESPN's answer can't be read", status_code=response.status_code)

    ask_league = with_retry(
        max_attempts=settings.retry_max_attempts,
        base_delay=settings.retry_base_delay,
        max_delay=settings.retry_max_delay,
    )(ask_league_once)

    def get_league(
        self,
        league_id: int,
        espn_s2: str,
        swid: str,
        year: int,
        views: Sequence[str],
        scoring_period_id: Optional[int] = None,
    ) -> dict:
        """`ask_league`, whether it has changed or not: ESPN's answer."""
        payload = self.ask_league(league_id, espn_s2, swid, year, views, scoring_period_id).payload
        assert payload is not None      # only a read with a fingerprint can come back without one
        return payload
