"""
Our one live copy of each fantasy league (Backboard row `next-infra-project`): asking ESPN whether a league has
changed, and storing what did. The only place that writes `league.league_copies`, `league.league_copy_days` and
`league.league_readers`; `cv_core.db.league_copy` reads them.

    refresh(league)     ask, and store what has changed

**One read is the whole league.** `VIEWS` answers with the teams, their rosters for the scoring period the league
is in, the matchups, the standings, the settings and the moves made. ESPN gives each answer a fingerprint (its
ETag); sent back, a league that hasn't changed answers empty, in a tenth of a second. `mRoster`, which the app's
own reads use, would not do: it carries live stats, so during games it changes every few seconds. `mMatchup`
has the same rosters without them.

**A period ahead is a read of its own** (`AHEAD_VIEWS`, its rosters alone). The next one is asked about whenever the
league's answer has changed, and with each look after a move until all of them have been (what was just said of it can
trail the move too, and a page draws it meanwhile). All of them are after a move, since a lineup set for a later day shows up there as one,
and once an hour whatever happened, for what no move tells of. A score or a lock is no move, and during games the
league's answer changes with nearly every look. Each has a fingerprint too, so one that stands costs next to nothing.

**The free agents are a read of their own** (`FREE_AGENT_VIEWS`): the most owned players no team has. It goes out
beside the league's own.

**After a move the periods ahead are owed a read**, and the copy says so (`days_checked_at` is empty): whoever draws
one of them reads ESPN itself until they have had it. The look that saw the move doesn't ask, the next one does, a
moment later (TRAILS): ESPN's answers can trail a move by that, and one that did would stand for an hour.

**A period that ends is read once more**, as it ended, and then never again.

**Every account in the league may see the copy**, if its own sign-in reads the league at ESPN. The copy is read with one
of them, and the others are asked about beside it every few minutes (READERS_EVERY) with the smallest read there is.

**The version goes up when something kept has changed**, not whenever ESPN says so. What isn't kept: the
matchups' own roster lists, whose order ESPN shuffles and which nothing reads; when a player was last in the news,
which moves all day and nothing reads either; the order of the free agents, which ESPN works out anew every hour from
who is owned the most (the newest order is stored, under the version there is); the points of a day that isn't over, which move with every look during
games (every page takes them from the box scores); and what ESPN shows only the manager it belongs to (a waiver claim
that hasn't run, a watch list, a member's own settings), because everyone in the league reads one copy. The log says
which fields moved (`moved`), so that one more of the kind is seen. It matters: each version is pushed to every page
that shows the league (services/steps/league_flow.py), and the page reads it again.

Everything here blocks: the database half (`_load`, `store`) and ESPN's (`_ask`) each run in a thread, and no
connection to the database is held while ESPN is asked.
"""

from __future__ import annotations

import asyncio
import json
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Container, Iterable, Optional

from peewee import JOIN, fn

from core.settings import settings
from cv_core.crypto import CredentialDecryptionError
from cv_core.db import credentials
from cv_core.db.league_copy import FREE_AGENTS
from cv_core.db.models.league_copies import LeagueCopy, LeagueCopyDay, LeagueReader
from cv_core.db.models.leagues import League
from cv_core.db.models.teams import Team
from cv_core.db.saved_teams import of_an_account
from cv_core.logging import get_logger
from cv_core.resilience import CircuitBreakerError, ClientError, RetryableError
from cv_core.season import season_from_year
from cv_core.season_calendar import date_for_espn_scoring_period
from db.base import db, run_in_db_thread
from sources.espn import ESPNExtractor, LeagueAnswer, ProviderAuthError

log = get_logger("league_copy")

NO_SEASON = 1900            # ESPN leaves out a player's stat lines only when asked for a season he didn't play
VIEWS = ("mTeam", "mMatchup", "mSettings", "mTransactions2", "mStandings", "mSchedule")
AHEAD_VIEWS = ("mMatchup",)
READER_VIEWS = ("mStatus",)     # half a kilobyte
# mMatchup comes with the season's matchups: none of them, for the rosters alone
NO_MATCHUPS = {"x-fantasy-filter": json.dumps({"schedule": {"filterMatchupPeriodIds": {"value": [999]}}})}

FREE_AGENT_VIEWS = ("kona_player_info",)
# The most owned first, and none of their stat lines. In period 0 a player's lock doesn't follow his game, so the
# answer stands through a night
FREE_AGENT_PERIOD = 0
FREE_AGENTS_ALONE = {"x-fantasy-filter": json.dumps({"players": {
    "filterStatus": {"value": ["FREEAGENT", "WAIVERS"]}, "limit": FREE_AGENTS,
    "sortPercOwned": {"sortPriority": 1, "sortAsc": False},
    "sortDraftRanks": {"sortPriority": 100, "sortAsc": True, "value": "STANDARD"},
    "filterStatsForExternalIds": {"value": [NO_SEASON]}, "filterStatsForSourceIds": {"value": [0]},
    "filterStatsForSplitTypeIds": {"value": [0]}}})}

# How many periods ahead are kept (the furthest a lineup is planned here), and how many that ended while
# nobody was looking are still read as they ended
AHEAD = 14
BEHIND = 14
# How often every period ahead is asked about when nothing says one has changed
AHEAD_EVERY = timedelta(hours=1)
# How often the other accounts' sign-ins are asked about: well within the time that an answer holds (cv_core's READS_FOR)
READERS_EVERY = timedelta(minutes=10)
# How far ESPN's answers may trail a move: a second at most in the 80 we sent in the week to Dec 28, 2026
TRAILS = timedelta(seconds=5)
# ESPN reads at once, for the periods ahead
AT_ONCE = 6

SIDES = ("home", "away")
# One manager's own, beside the roster, which is kept by period
NOT_EVERYONES = frozenset({"watchList", "draftStrategy"})
ROSTERS_OF_A_MATCHUP = frozenset({"rosterForMatchupPeriod", "rosterForMatchupPeriodDelayed",
                                  "rosterForCurrentScoringPeriod"})
# What is kept of a free agent: whether he can be had, and since when; and who he is
OF_A_FREE_AGENT = ("id", "onTeamId", "status", "waiverProcessDate")
FACTS_OF_A_FREE_AGENT = ("id", "fullName", "defaultPositionId", "eligibleSlots", "proTeamId", "injured", "injuryStatus")
# ESPN moves it with every note on a player
NEWS = "lastNewsDate"
# What a player, and his team, have scored on the day: kept once the day is over
SCORED = "appliedStatTotal"
MOVED = 20                  # fields that moved, named in the log


class LeagueUnreadable(Exception):
    """ESPN refused the sign-in of every member of the league we know."""


@dataclass(frozen=True)
class SignIn:
    team_id: int
    user_id: int
    espn_s2: str
    swid: str
    asked_at: Optional[datetime] = None     # when ESPN was last asked about it beside another one


@dataclass(frozen=True)
class Known:
    """A league, who can read it, and what the copy says of it."""

    league_id: int
    espn_id: int
    season: int
    sign_ins: tuple[SignIn, ...]        # the one that read it last first
    version: int = 0                    # 0: there is no copy yet
    period: Optional[int] = None
    last_period: Optional[int] = None   # the season's
    etag: Optional[str] = None
    free_agents_etag: Optional[str] = None
    changed_at: Optional[datetime] = None
    ahead_checked_at: Optional[datetime] = None                       # None: they are owed a read
    etags: dict[int, Optional[str]] = field(default_factory=dict)     # of each period kept


@dataclass(frozen=True)
class Reading:
    """What ESPN said about a league: the league itself, and the periods it was asked for."""

    sign_in: SignIn
    league: LeagueAnswer
    free_agents: LeagueAnswer
    period: int
    periods: dict[int, LeagueAnswer]
    ahead_asked: bool                   # every period ahead, not the next one alone
    readers: dict[int, bool]            # {team: whether its account reads the league too}, of those asked about


@dataclass(frozen=True)
class Copied:
    """What became of the copy."""

    known: Known                        # the league, and the copy as it was
    version: int
    period: int
    last_period: Optional[int]
    changed: tuple[str, ...]            # "league", "free agents", and the periods by number
    read_as: SignIn
    moved: tuple[str, ...] = ()         # the names of the fields that did, of the league as it is now
    ahead_owed: bool = False            # the periods ahead are to be asked about: somebody has made a move


# ------------------------------- which leagues ------------------------------- #


# The season's last period, as the copy has it
LAST_PERIOD = fn.jsonb_extract_path_text(LeagueCopy.answer, "status", "finalScoringPeriod").cast("integer")


def _ours():
    """This season's ESPN leagues that somebody here has a team in."""
    return (League.provider == "espn") & (League.sport == "nba") & (League.season == settings.espn_year)


def leagues() -> list[tuple[int, Optional[datetime]]]:
    """Every league there is to keep, with when its copy was last checked: those an account has a team in, not
    those only guests look at. One whose season is over has nothing left to ask about. Blocking DB."""
    over = fn.COALESCE(LeagueCopy.scoring_period_id > LAST_PERIOD, False)
    rows = (League.select(League.id, LeagueCopy.checked_at)
            .join(LeagueCopy, JOIN.LEFT_OUTER, on=(LeagueCopy.league == League.id))
            .where(_ours() & ~over & League.id.in_(
                Team.select(Team.league).where(Team.league.is_null(False) & of_an_account())))
            .order_by(League.id))
    return list(rows.tuples())


def _load(league_id: int) -> Optional[Known]:
    league = League.get_or_none((League.id == league_id) & _ours())
    if league is None:
        return None
    copy = (LeagueCopy
            .select(LeagueCopy.version, LeagueCopy.scoring_period_id, LeagueCopy.etag, LeagueCopy.free_agents_etag,
                    LeagueCopy.read_as, LeagueCopy.changed_at, LeagueCopy.days_checked_at,
                    LAST_PERIOD.alias("last_period"))
            .where(LeagueCopy.league == league_id).namedtuples().first())
    teams = sorted(Team.select().where((Team.league == league_id) & of_an_account()).order_by(Team.team_id),
                   key=lambda team: copy is None or team.team_id != copy.read_as)
    asked = dict(LeagueReader.select(LeagueReader.team, LeagueReader.asked_at)
                 .where(LeagueReader.league == league_id).tuples()) if len(teams) > 1 else {}
    sign_ins = tuple(s for s in (_sign_in(team, asked.get(team.team_id)) for team in teams) if s is not None)
    if not sign_ins:
        return None
    known = Known(league_id, int(league.provider_league_id), league.season, sign_ins)
    if copy is None:
        return known
    etags = (LeagueCopyDay.select(LeagueCopyDay.scoring_period_id, LeagueCopyDay.etag)
             .where((LeagueCopyDay.league == league_id)
                    & (LeagueCopyDay.scoring_period_id >= copy.scoring_period_id)).tuples())
    return replace(known, version=copy.version, period=copy.scoring_period_id, last_period=copy.last_period,
                   etag=copy.etag, free_agents_etag=copy.free_agents_etag, changed_at=copy.changed_at,
                   ahead_checked_at=copy.days_checked_at, etags=dict(etags))


def _sign_in(team: Team, asked_at: Optional[datetime]) -> Optional[SignIn]:
    """A member's sign-in at ESPN, empty for one who gave none (a public league reads without)."""
    try:
        info = credentials.hydrate(team, json.loads(team.league_info or "{}"))
    except (CredentialDecryptionError, ValueError):
        log.warning("league_copy_sign_in_unreadable", team_id=team.team_id)
        return None
    return SignIn(team.team_id, team.user_id_id, info.get("espn_s2") or "", info.get("swid") or "", asked_at)


# ------------------------------- asking ESPN ------------------------------- #


def _ask(known: Known, now: datetime, espn: ESPNExtractor) -> Reading:
    refused: dict[int, bool] = {}
    for sign_in in known.sign_ins:
        try:
            reading = _ask_as(sign_in, known, now, espn)
        except ProviderAuthError as no:
            log.warning("league_copy_refused", league_id=known.league_id, team_id=sign_in.team_id,
                        status_code=no.status_code)
            refused[sign_in.team_id] = False
        else:
            return replace(reading, readers={**reading.readers, **refused})
    raise LeagueUnreadable(f"ESPN refused all {len(known.sign_ins)} sign-ins for league {known.league_id}")


def _ask_as(sign_in: SignIn, known: Known, now: datetime, espn: ESPNExtractor) -> Reading:
    def ask(views: Iterable[str], period: Optional[int] = None, **how) -> LeagueAnswer:
        return espn.ask_league(known.espn_id, sign_in.espn_s2, sign_in.swid, known.season, tuple(views), period, **how)

    def reads(other: SignIn) -> Optional[bool]:
        """Whether this sign-in reads the league too; None when ESPN didn't say. The look waits for it, so it is
        asked once: the next look asks again."""
        try:
            espn.ask_league_once(known.espn_id, other.espn_s2, other.swid, known.season, READER_VIEWS)
        except ProviderAuthError:
            return False
        except (RetryableError, ClientError, CircuitBreakerError) as unanswered:
            log.warning("league_reader_not_asked", league_id=known.league_id, team_id=other.team_id, error=str(unanswered))
            return None
        return True

    with ThreadPoolExecutor(AT_ONCE) as pool:
        def ask_days(periods: Iterable[int]) -> dict[int, Future[LeagueAnswer]]:
            return {p: pool.submit(ask, AHEAD_VIEWS, p, etag=known.etags.get(p), headers=NO_MATCHUPS) for p in periods}

        free_agents = pool.submit(ask, FREE_AGENT_VIEWS, FREE_AGENT_PERIOD, etag=known.free_agents_etag,
                                  headers=FREE_AGENTS_ALONE)
        league = ask(VIEWS, etag=known.etag)
        if league.payload is not None:
            period, last = _period(league.payload), _last_period(league.payload)
        else:
            assert known.period is not None     # ESPN only says "as it was" of a league we have
            period, last = known.period, known.last_period
        ahead_due, owed = _ahead_due(known, now), known.ahead_checked_at is None
        furthest = period + (AHEAD if ahead_due else 1 if owed or league.payload is not None else 0)
        wanted = range(period + 1, min(furthest, last or furthest) + 1)
        ended = range(max(known.period, period - BEHIND), period) if known.period is not None else range(0)
        asked = ask_days((*ended, *wanted))
        others = {other.team_id: pool.submit(reads, other) for other in known.sign_ins
                  if other.user_id != sign_in.user_id
                  and (other.asked_at is None or now - other.asked_at >= READERS_EVERY)}
    said = {team: answer.result() for team, answer in others.items()}
    return Reading(sign_in, league, free_agents.result(), period, {p: answer.result() for p, answer in asked.items()},
                   ahead_due, {team: answer for team, answer in said.items() if answer is not None})


def _ahead_due(known: Known, now: datetime) -> bool:
    if known.ahead_checked_at is not None:
        return now - known.ahead_checked_at >= AHEAD_EVERY
    return known.changed_at is None or now - known.changed_at >= TRAILS


def _period(payload: dict) -> int:
    """The scoring period the answer's rosters are for: the one the league is in, when none was asked for."""
    return int(payload["scoringPeriodId"])


def _last_period(payload: dict) -> Optional[int]:
    return (payload.get("status") or {}).get("finalScoringPeriod")


# ------------------------------- what is kept ------------------------------- #


def without_rosters(payload: dict) -> dict:
    """ESPN's answer as the copy keeps it: everything but the rosters, today's points so far, and what isn't
    everyone's to see."""
    today = str(_period(payload))
    kept = {
        **{k: v for k, v in payload.items() if k != "members"},
        "teams": [{k: v for k, v in team.items() if k != "roster" and k not in NOT_EVERYONES}
                  for team in payload.get("teams") or []],
        "schedule": [{**matchup, **{side: _side(matchup[side], today) for side in SIDES if matchup.get(side)}}
                     for matchup in payload.get("schedule") or []],
    }
    if "transactions" in payload:
        kept["transactions"] = [t for t in payload["transactions"] or []
                                if not t.get("isPending") and t.get("status") != "PENDING"]
    return kept


def _side(side: dict, today: str) -> dict:
    kept = {k: v for k, v in side.items() if k not in ROSTERS_OF_A_MATCHUP}
    if "pointsByScoringPeriod" in kept:
        kept["pointsByScoringPeriod"] = _but(kept["pointsByScoringPeriod"] or {}, {today})
    return kept


def rosters(payload: dict, *, over: bool = False) -> list[dict]:
    """Every team's roster in the answer, in the order of the teams. One not drafted yet is empty. `over`: the day it
    is for has ended, so what was scored on it stands."""
    left_out = frozenset() if over else frozenset({SCORED})
    return [{"id": team["id"], "roster": {**_but(team.get("roster") or {}, left_out), "entries": [
        _entry(entry, left_out) for entry in (team.get("roster") or {}).get("entries") or []]}}
        for team in payload.get("teams") or []]


def _entry(entry: dict, left_out: frozenset[str]) -> dict:
    pool = _but(entry["playerPoolEntry"], left_out)
    return {**entry, "pendingTransactionIds": None, "playerPoolEntry": {**pool, "player": _but(pool["player"], {NEWS})}}


def _but(said: dict, left_out: Container[str]) -> dict:
    return {k: v for k, v in said.items() if k not in left_out}


def free_agents(payload: dict) -> list[dict]:
    """The players no team has, in ESPN's order, with what is kept of each."""
    return [{**{k: found[k] for k in OF_A_FREE_AGENT if k in found},
             "player": {k: found["player"][k] for k in FACTS_OF_A_FREE_AGENT if k in found["player"]}}
            for found in payload.get("players") or []]


def _by_id(free: Optional[list[dict]]) -> dict[str, dict]:
    return {str(player["id"]): player for player in free or []}


def moved(before: object, after: object, at: str = "") -> set[str]:
    """The names of the fields that differ between two answers, never what they say: `teams.roster.entries` for
    players who came or went, `free_agents.#` for one of the free agents, `schedule.home.totalPoints` for a score."""
    if before == after:
        return set()
    if isinstance(before, dict) and isinstance(after, dict):
        return {name for key in before.keys() | after.keys()
                for name in moved(before.get(key), after.get(key), f"{at}.{_name(key)}" if at else _name(key))}
    if isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
        return {name for old, new in zip(before, after) for name in moved(old, new, at)}
    return {at}


def _name(key: str) -> str:
    """A field's name; a number or an id that stands in place of one is `#`."""
    return key if key.isidentifier() else "#"


def store(known: Known, reading: Reading, now: datetime) -> Optional[Copied]:
    """Store what has changed, as one version. None when another look stored one since `known` was loaded: what
    was read may be older than that. Blocking DB."""
    league, period = reading.league.payload, reading.period
    found = {p: rosters(answer.payload, over=p < period) for p, answer in reading.periods.items()
             if answer.payload is not None}
    if league is not None:
        found[period] = rosters(league)
    answer = without_rosters(league) if league is not None else None
    free = free_agents(reading.free_agents.payload) if reading.free_agents.payload is not None else None
    with db.atomic():
        copy = LeagueCopy.select(LeagueCopy.version, LeagueCopy.answer, LeagueCopy.free_agents).where(
            LeagueCopy.league == known.league_id).for_update().namedtuples().first()
        if (copy.version if copy is not None else 0) != known.version:
            return None
        before = dict(LeagueCopyDay.select(LeagueCopyDay.scoring_period_id, LeagueCopyDay.teams).where(
            (LeagueCopyDay.league == known.league_id) & LeagueCopyDay.scoring_period_id.in_([0, *found])).tuples())
        changed = [p for p in sorted(found) if before.get(p) != found[p]]
        league_changed = answer is not None and (copy is None or answer != copy.answer)
        free_moved = free is not None and (copy is None or free != copy.free_agents)
        free_changed = free_moved and (copy is None or _by_id(free) != _by_id(copy.free_agents))
        version = known.version + (1 if changed or league_changed or free_changed else 0)
        moves_made = copy is not None and league is not None and (
            period != known.period or _moves(answer, found[period]) != _moves(copy.answer, before.get(period) or []))
        ahead_owed = moves_made or (known.ahead_checked_at is None and not reading.ahead_asked)
        # When it was seen, not when it was asked for: ESPN can take a while, and TRAILS counts from here
        changed_at = datetime.now(timezone.utc)

        row = {"scoring_period_id": period, "etag": reading.league.etag, "free_agents_etag": reading.free_agents.etag,
               "read_as": reading.sign_in.team_id, "checked_at": now,
               **({"days_checked_at": None} if ahead_owed else {"days_checked_at": now} if reading.ahead_asked else {}),
               **({"answer": answer} if league_changed else {}), **({"free_agents": free} if free_moved else {}),
               **({"version": version, "changed_at": changed_at} if version > known.version else {})}
        if copy is not None:
            LeagueCopy.update(**row).where(LeagueCopy.league == known.league_id).execute()
        elif LeagueCopy.insert(league=known.league_id, **row).on_conflict_ignore().execute() is None:
            return None
        if reading.readers:
            LeagueReader.insert_many([{"team": team, "league": known.league_id, "reads": reads, "asked_at": now}
                                      for team, reads in reading.readers.items()]).on_conflict(
                conflict_target=[LeagueReader.team],
                preserve=[LeagueReader.league, LeagueReader.reads, LeagueReader.asked_at]).execute()
        season = season_from_year(known.season - 1)
        for p, teams in found.items():
            # The league's own read fills the period it is in, so that one gets no fingerprint
            etag = reading.periods[p].etag if p != period else None
            if p in changed:
                LeagueCopyDay.insert(
                    league=known.league_id, scoring_period_id=p, starts_on=date_for_espn_scoring_period(p, season),
                    version=version, teams=teams, etag=etag, changed_at=changed_at,
                ).on_conflict(
                    conflict_target=[LeagueCopyDay.league, LeagueCopyDay.scoring_period_id],
                    preserve=[LeagueCopyDay.version, LeagueCopyDay.teams, LeagueCopyDay.etag, LeagueCopyDay.changed_at],
                ).execute()
            elif p != period:
                LeagueCopyDay.update(etag=etag).where((LeagueCopyDay.league == known.league_id)
                                                      & (LeagueCopyDay.scoring_period_id == p)).execute()
    names = set()
    if copy is not None:        # what is new altogether has no field that moved
        names |= moved(copy.answer, answer) if league_changed else set()
        names |= moved(_by_id(copy.free_agents), _by_id(free), "free_agents") if free_changed else set()
        names |= moved(before[period], found[period], "teams") if period in changed and period in before else set()
    return Copied(
        known, version, period, _last_period(league) if league is not None else known.last_period,
        (*(["league"] if league_changed else []), *(["free agents"] if free_changed else []), *map(str, changed)),
        reading.sign_in, tuple(sorted(names)[:MOVED]), ahead_owed)


def _moves(answer: Optional[dict], teams: list[dict]) -> tuple[object, set[tuple]]:
    """What shows that somebody has made a move: the moves themselves, and who is where. A lock, an injury word or a
    score is none, and leaves the periods ahead as they are."""
    return (answer or {}).get("transactions") or [], {
        (team["id"], entry["playerId"], entry["lineupSlotId"]) for team in teams for entry in team["roster"]["entries"]}


async def refresh(league_id: int, espn: ESPNExtractor) -> Optional[Copied]:
    """Ask ESPN whether the league has changed, and store what did. None when there is no such league to keep.

    Raises LeagueUnreadable when ESPN takes no member's sign-in, and what the extractor raises when ESPN doesn't
    answer. Either way the copy is as it was, and says when it was last checked."""
    for _ in range(2):
        known = await run_in_db_thread(_load, league_id)
        if known is None:
            return None
        now = datetime.now(timezone.utc)
        reading = await asyncio.to_thread(_ask, known, now, espn)
        copied = await run_in_db_thread(store, known, reading, now)
        if copied is not None:
            if copied.changed:
                log.info("league_copy_changed", league_id=league_id, copy_version=copied.version, period=copied.period,
                         changed=copied.changed, moved=copied.moved)
            return copied
    raise RuntimeError(f"other looks at league {league_id} kept storing it first")
