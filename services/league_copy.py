"""
Our one live copy of each fantasy league (Backboard row `next-infra-project`): asking ESPN whether a league has
changed, and storing what did. The only place that writes `usr.league_copies` and `usr.league_copy_days`;
`cv_core.db.league_copy` reads them.

    refresh(league)     ask, and store what has changed

**One read is the whole league.** `VIEWS` answers with the teams, their rosters for the scoring period the league
is in, the matchups, the standings, the settings and the moves made. ESPN gives each answer a fingerprint (its
ETag); sent back, a league that hasn't changed answers empty, in a tenth of a second. `mRoster`, which the app's
own reads use, would not do: it carries live stats, so during games it changes every few seconds. `mMatchup`
has the same rosters without them.

**A period ahead is a read of its own** (`AHEAD_VIEWS`, its rosters alone), asked for whenever the league's
answer has changed, since a lineup set for a later day shows up there as a move, and once an hour whatever
happened, for what no move tells of. Each has a fingerprint too, so one that stands costs next to nothing.

**A period that ends is read once more**, as it ended, and then never again.

**The version goes up when something kept has changed**, not whenever ESPN says so. What isn't kept: the
matchups' own roster lists, whose order ESPN shuffles and which nothing reads, and what ESPN shows only the
manager it belongs to (a waiver claim that hasn't run, a watch list, a member's own settings), because everyone
in the league reads one copy.

Everything here blocks: the database half (`_load`, `store`) and ESPN's (`_ask`) each run in a thread, and no
connection to the database is held while ESPN is asked.
"""

from __future__ import annotations

import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Iterable, Optional

from peewee import JOIN, fn

from core.settings import settings
from cv_core.crypto import CredentialDecryptionError
from cv_core.db import credentials
from cv_core.db.models.league_copies import LeagueCopy, LeagueCopyDay
from cv_core.db.models.leagues import League
from cv_core.db.models.teams import Team
from cv_core.db.saved_teams import of_an_account
from cv_core.logging import get_logger
from cv_core.season import season_from_year
from cv_core.season_calendar import date_for_espn_scoring_period
from db.base import db, run_in_db_thread
from pipelines.extractors.espn import ESPNExtractor, LeagueAnswer, ProviderAuthError

log = get_logger("league_copy")

VIEWS = ("mTeam", "mMatchup", "mSettings", "mTransactions2", "mStandings", "mSchedule")
AHEAD_VIEWS = ("mMatchup",)
# mMatchup comes with the season's matchups: none of them, for the rosters alone
NO_MATCHUPS = {"x-fantasy-filter": json.dumps({"schedule": {"filterMatchupPeriodIds": {"value": [999]}}})}

# How many periods ahead are kept (the furthest a lineup is planned here), and how many that ended while
# nobody was looking are still read as they ended
AHEAD = 14
BEHIND = 14
# How often every period ahead is asked about when nothing says one has changed
AHEAD_EVERY = timedelta(hours=1)
# ESPN reads at once, for the periods ahead
AT_ONCE = 6

SIDES = ("home", "away")
# One manager's own, beside the roster, which is kept by period
NOT_EVERYONES = frozenset({"watchList", "draftStrategy"})
ROSTERS_OF_A_MATCHUP = frozenset({"rosterForMatchupPeriod", "rosterForMatchupPeriodDelayed",
                                  "rosterForCurrentScoringPeriod"})


class LeagueUnreadable(Exception):
    """ESPN refused the sign-in of every member of the league we know."""


@dataclass(frozen=True)
class SignIn:
    team_id: int
    espn_s2: str
    swid: str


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
    ahead_checked_at: Optional[datetime] = None
    etags: dict[int, Optional[str]] = field(default_factory=dict)     # of each period kept


@dataclass(frozen=True)
class Reading:
    """What ESPN said about a league: the league itself, and the periods it was asked for."""

    sign_in: SignIn
    league: LeagueAnswer
    period: int
    periods: dict[int, LeagueAnswer]
    ahead_asked: bool


@dataclass(frozen=True)
class Copied:
    """What became of the copy."""

    known: Known                        # the league, and the copy as it was
    version: int
    period: int
    last_period: Optional[int]
    changed: tuple[str, ...]            # "league", and the periods by number
    read_as: SignIn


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
            .select(LeagueCopy.version, LeagueCopy.scoring_period_id, LeagueCopy.etag, LeagueCopy.read_as,
                    LeagueCopy.days_checked_at,
                    LAST_PERIOD.alias("last_period"))
            .where(LeagueCopy.league == league_id).namedtuples().first())
    teams = sorted(Team.select().where((Team.league == league_id) & of_an_account()).order_by(Team.team_id),
                   key=lambda team: copy is None or team.team_id != copy.read_as)
    sign_ins = tuple(s for s in map(_sign_in, teams) if s is not None)
    if not sign_ins:
        return None
    known = Known(league_id, int(league.provider_league_id), league.season, sign_ins)
    if copy is None:
        return known
    etags = (LeagueCopyDay.select(LeagueCopyDay.scoring_period_id, LeagueCopyDay.etag)
             .where((LeagueCopyDay.league == league_id)
                    & (LeagueCopyDay.scoring_period_id >= copy.scoring_period_id)).tuples())
    return Known(league_id, known.espn_id, known.season, sign_ins, copy.version, copy.scoring_period_id,
                 copy.last_period, copy.etag, copy.days_checked_at, dict(etags))


def _sign_in(team: Team) -> Optional[SignIn]:
    """A member's sign-in at ESPN, empty for one who gave none (a public league reads without)."""
    try:
        info = credentials.hydrate(team, json.loads(team.league_info or "{}"))
    except (CredentialDecryptionError, ValueError):
        log.warning("league_copy_sign_in_unreadable", team_id=team.team_id)
        return None
    return SignIn(team.team_id, info.get("espn_s2") or "", info.get("swid") or "")


# ------------------------------- asking ESPN ------------------------------- #


def _ask(known: Known, now: datetime, espn: ESPNExtractor) -> Reading:
    for sign_in in known.sign_ins:
        try:
            return _ask_as(sign_in, known, now, espn)
        except ProviderAuthError as refused:
            log.warning("league_copy_refused", league_id=known.league_id, team_id=sign_in.team_id,
                        status_code=refused.status_code)
    raise LeagueUnreadable(f"ESPN refused all {len(known.sign_ins)} sign-ins for league {known.league_id}")


def _ask_as(sign_in: SignIn, known: Known, now: datetime, espn: ESPNExtractor) -> Reading:
    def ask(views: Iterable[str], period: Optional[int] = None, **how) -> LeagueAnswer:
        return espn.ask_league(known.espn_id, sign_in.espn_s2, sign_in.swid, known.season, tuple(views), period, **how)

    league = ask(VIEWS, etag=known.etag)
    if league.payload is not None:
        period, last = _period(league.payload), _last_period(league.payload)
    else:
        assert known.period is not None     # ESPN only says "as it was" of a league we have
        period, last = known.period, known.last_period
    ahead_asked = (league.payload is not None or known.ahead_checked_at is None
                   or now - known.ahead_checked_at >= AHEAD_EVERY)
    wanted = range(period + 1, min(period + AHEAD, last or period + AHEAD) + 1) if ahead_asked else range(0)
    ended = range(max(known.period, period - BEHIND), period) if known.period is not None else range(0)
    with ThreadPoolExecutor(AT_ONCE) as pool:
        asked = {p: pool.submit(ask, AHEAD_VIEWS, p, etag=known.etags.get(p), headers=NO_MATCHUPS)
                 for p in (*ended, *wanted)}
    return Reading(sign_in, league, period, {p: answer.result() for p, answer in asked.items()}, ahead_asked)


def _period(payload: dict) -> int:
    """The scoring period the answer's rosters are for: the one the league is in, when none was asked for."""
    return int(payload["scoringPeriodId"])


def _last_period(payload: dict) -> Optional[int]:
    return (payload.get("status") or {}).get("finalScoringPeriod")


# ------------------------------- what is kept ------------------------------- #


def without_rosters(payload: dict) -> dict:
    """ESPN's answer as the copy keeps it: everything but the rosters, and what isn't everyone's to see."""
    kept = {
        **{k: v for k, v in payload.items() if k != "members"},
        "teams": [{k: v for k, v in team.items() if k != "roster" and k not in NOT_EVERYONES}
                  for team in payload.get("teams") or []],
        "schedule": [{**matchup, **{side: _without_its_rosters(matchup[side]) for side in SIDES if matchup.get(side)}}
                     for matchup in payload.get("schedule") or []],
    }
    if "transactions" in payload:
        kept["transactions"] = [t for t in payload["transactions"] or []
                                if not t.get("isPending") and t.get("status") != "PENDING"]
    return kept


def _without_its_rosters(side: dict) -> dict:
    return {k: v for k, v in side.items() if k not in ROSTERS_OF_A_MATCHUP}


def rosters(payload: dict) -> list[dict]:
    """Every team's roster in the answer, in the order of the teams. One not drafted yet is empty."""
    return [{"id": team["id"], "roster": {**(team.get("roster") or {}), "entries": [
        {**entry, "pendingTransactionIds": None} for entry in (team.get("roster") or {}).get("entries") or []]}}
        for team in payload.get("teams") or []]


def store(known: Known, reading: Reading, now: datetime) -> Optional[Copied]:
    """Store what has changed, as one version. None when another look stored one since `known` was loaded: what
    was read may be older than that. Blocking DB."""
    league, period = reading.league.payload, reading.period
    found = {p: rosters(answer.payload) for p, answer in reading.periods.items() if answer.payload is not None}
    if league is not None:
        found[period] = rosters(league)
    with db.atomic():
        held = LeagueCopy.select(LeagueCopy.version).where(LeagueCopy.league == known.league_id).for_update().scalar()
        if (held or 0) != known.version:
            return None
        before = dict(LeagueCopyDay.select(LeagueCopyDay.scoring_period_id, LeagueCopyDay.teams).where(
            (LeagueCopyDay.league == known.league_id) & LeagueCopyDay.scoring_period_id.in_([0, *found])).tuples())
        changed = [p for p in sorted(found) if before.get(p) != found[p]]
        answer = without_rosters(league) if league is not None else None
        league_changed = answer is not None and answer != LeagueCopy.select(LeagueCopy.answer).where(
            LeagueCopy.league == known.league_id).scalar()
        version = known.version + (1 if changed or league_changed else 0)

        row = {"scoring_period_id": period, "etag": reading.league.etag, "read_as": reading.sign_in.team_id,
               "checked_at": now, **({"days_checked_at": now} if reading.ahead_asked else {}),
               **({"answer": answer} if league_changed else {}),
               **({"version": version, "changed_at": now} if version > known.version else {})}
        if held is not None:
            LeagueCopy.update(**row).where(LeagueCopy.league == known.league_id).execute()
        elif LeagueCopy.insert(league=known.league_id, **row).on_conflict_ignore().execute() is None:
            return None
        season = season_from_year(known.season - 1)
        for p, teams in found.items():
            # The league's own read fills the period it is in, so that one gets no fingerprint
            etag = reading.periods[p].etag if p != period else None
            if p in changed:
                LeagueCopyDay.insert(
                    league=known.league_id, scoring_period_id=p, starts_on=date_for_espn_scoring_period(p, season),
                    version=version, teams=teams, etag=etag, changed_at=now,
                ).on_conflict(
                    conflict_target=[LeagueCopyDay.league, LeagueCopyDay.scoring_period_id],
                    preserve=[LeagueCopyDay.version, LeagueCopyDay.teams, LeagueCopyDay.etag, LeagueCopyDay.changed_at],
                ).execute()
            elif p != period:
                LeagueCopyDay.update(etag=etag).where((LeagueCopyDay.league == known.league_id)
                                                      & (LeagueCopyDay.scoring_period_id == p)).execute()
    last = _last_period(league) if league is not None else known.last_period
    return Copied(known, version, period, last, (*(["league"] if league_changed else []), *map(str, changed)), reading.sign_in)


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
                log.info("league_copy_changed", league_id=league_id, version=copied.version, period=copied.period,
                         changed=copied.changed)
            return copied
    raise RuntimeError(f"other looks at league {league_id} kept storing it first")
