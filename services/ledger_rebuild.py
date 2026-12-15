"""
The move ledger's rebuild ("Facts in Python, processing in Rust", step 3b):
every add and drop each team in a league made, who made it, and what it earned.

Moved here from the backend's services/move_ledger.py. The facts are read
here; what each move earned is scored by the features service (POST
/v1/ledger/score, the fantasy crate's `ledger`). The backend's copy stays until
step 7 as the move_ledger pipeline's fallback (the features service not set up,
or failing): until then the reading half below is a temporary second copy of
it, to change in both places or not at all, and it is deleted with the
backend's at step 7 rather than moved to cv-core.

Moves are read off usr.lineup_snapshots, not off Court Vision's own writes: a
player on a team's day-N roster who was not on its previous stored day is an
add that counted from day N, and the other way round a drop. That sees every
move the same way, whoever made it (the desk, a scheduled pickup, a stream
lane, a proposal Dime made and the user sent, ESPN itself, a waiver claim, a
rival), and it sees only moves that really happened. Court Vision's own writes
(usr.roster_moves transactions that went through) then say who made a move: a
write counts from its own day or, sent after the first tip or the day before
for a scheduled pickup, up to two days later (`MATCH_DAYS`). A write's add and
drop are one paired move; the moves no write explains are `outside`, and the
day's lone add and lone drop on a team are paired with each other (a 1:1 swap,
or a 1-for-1 trade), anything less clear stays unpaired.

What a move earned is scored from the box scores (nba.player_game_stats, the
fantasy season types) with the league's own scoring (cv_core.league_scoring),
over three windows that start on the day it counted: the day itself, the rest
of that matchup, and two weeks. The request carries each move's day, its
matchup's last day, the add's days in an active slot on this team, and every
game line of the players the moves touched; the answer is each move's three
windows, stored as the row's `windows` with `held_through` (the add's last day on the
team) and `through` (the team's last stored day this rebuild read) beside them.

The ledger is derived data: `rebuild_league` replaces a league's rows whole in
one transaction, so a rerun is always safe and the first run back-fills the
season from opening night. ESPN only, like the snapshots.
"""

from __future__ import annotations

import json
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Callable, Iterable, Optional

import requests
from cv_core.league_scoring import LeagueScoring, resolve_league_scoring
from cv_core.scoring_vocab import COUNTING_KEYS, STATS
from peewee import fn

from core.logging import get_logger
from core.settings import settings as default_settings
from db.base import db
from db.models.lineup_snapshots import LineupSnapshot, LineupSnapshotPlayer
from db.models.move_outcomes import MoveOutcome
from db.models.nba.player_game_stats import PlayerGameStats
from services import schedule_service
from utils.espn_helpers import ACTIVE_SLOT_IDS

log = get_logger("ledger_rebuild")

TWO_WEEKS = 14
MATCH_DAYS = 2                                  # a write counts from its day, or up to two days later
WRITTEN = ("applied", "applied_unverified")
ACTIVE_LEAGUE_DAYS = 21                         # leagues with a snapshot this recent are rebuilt
SEASON_MARGIN_DAYS = 60                         # writes this far outside a league's stored days are another season's
ROW_KEYS = ("pts", "reb", "ast", "stl", "blk", "tov", "fgm", "fga", "fg3m", "fg3a", "ftm", "fta", "min")

FEATURES_LEDGER_PATH = "/v1/ledger/score"
CONNECT_TIMEOUT_SECONDS = 5.0
READ_TIMEOUT_SECONDS = 60.0


# ------------------------------- shapes ------------------------------- #


@dataclass(frozen=True, order=True)
class LeagueKey:
    provider: str
    provider_league_id: str
    season: int


@dataclass(frozen=True)
class DayRoster:
    """One team's stored roster on one ESPN day."""

    provider_team_id: int
    team_name: str
    scoring_period_id: int
    nba_date: date
    matchup_period_id: Optional[int]
    players: dict[int, tuple[str, int]]         # ESPN player id -> (name, lineup slot id)


@dataclass(frozen=True)
class Change:
    """A team's roster difference between two stored days."""

    day: DayRoster
    adds: tuple[tuple[int, str], ...]           # (ESPN id, name)
    drops: tuple[tuple[int, str], ...]


@dataclass(frozen=True)
class CvWrite:
    """A Court Vision add/drop that went through, and who made it."""

    roster_move_id: int
    team_id: int
    provider_team_id: int
    scoring_period_id: int
    source: str                                 # you | scheduled | lane | dime
    adds: frozenset[int]
    drops: frozenset[int]
    proposal_id: Optional[int] = None
    forecast: Optional[dict] = None
    reason: Optional[str] = None


@dataclass
class Move:
    day: DayRoster
    add: Optional[tuple[int, str]]
    drop: Optional[tuple[int, str]]
    source: str
    write: Optional[CvWrite] = None

    @property
    def paired(self) -> bool:
        return self.add is not None and self.drop is not None


@dataclass
class League:
    key: LeagueKey
    days: list[DayRoster]
    cv_teams: dict[int, int]                    # provider team id -> usr.teams id
    writes: list[CvWrite] = field(default_factory=list)


class LedgerScoringFailed(RuntimeError):
    """The features service did not score a league's moves (unreachable, an error status, a
    refusal, an answer that doesn't read): the pipeline asks the backend instead."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason.split(":", 1)[0]


# ------------------------------- reading moves ------------------------------- #


def detect_changes(days: Iterable[DayRoster]) -> list[Change]:
    """Each team's adds and drops between consecutive stored days. A team's first stored
    day has nothing to compare with (the drafted roster), so it yields nothing."""
    by_team: dict[int, list[DayRoster]] = defaultdict(list)
    for day in days:
        by_team[day.provider_team_id].append(day)
    changes: list[Change] = []
    for team_days in by_team.values():
        team_days.sort(key=lambda d: d.scoring_period_id)
        for prev, cur in zip(team_days, team_days[1:]):
            adds = tuple(sorted((pid, cur.players[pid][0]) for pid in cur.players.keys() - prev.players.keys()))
            drops = tuple(sorted((pid, prev.players[pid][0]) for pid in prev.players.keys() - cur.players.keys()))
            if adds or drops:
                changes.append(Change(day=cur, adds=adds, drops=drops))
    changes.sort(key=lambda c: (c.day.scoring_period_id, c.day.provider_team_id))
    return changes


def attribute(changes: Iterable[Change], writes: Iterable[CvWrite]) -> list[Move]:
    """Turn roster changes into moves, each told by who made it.

    A Court Vision write explains the players it added or dropped when they changed on
    its own day or up to `MATCH_DAYS` later (the newest such write wins, and a write
    explains a player once). What no write explains is `outside`: a team's lone
    remaining add and lone remaining drop on a day are one paired move, anything else
    is one unpaired move per player."""
    by_team: dict[int, list[CvWrite]] = defaultdict(list)
    for w in writes:
        by_team[w.provider_team_id].append(w)
    for team_writes in by_team.values():
        team_writes.sort(key=lambda w: (w.scoring_period_id, w.roster_move_id), reverse=True)
    used: set[tuple[int, int]] = set()          # (roster_move_id, ESPN player id)

    moves: list[Move] = []
    for change in changes:
        period = change.day.scoring_period_id
        adds = dict(change.adds)
        drops = dict(change.drops)
        for w in by_team.get(change.day.provider_team_id, ()):
            if not (period - MATCH_DAYS <= w.scoring_period_id <= period):
                continue
            add_id = next((pid for pid in sorted(w.adds) if pid in adds and (w.roster_move_id, pid) not in used), None)
            drop_id = next((pid for pid in sorted(w.drops) if pid in drops and (w.roster_move_id, pid) not in used), None)
            if add_id is None and drop_id is None:
                continue
            add = (add_id, adds.pop(add_id)) if add_id is not None else None
            drop = (drop_id, drops.pop(drop_id)) if drop_id is not None else None
            used.update((w.roster_move_id, pid) for pid in (add_id, drop_id) if pid is not None)
            moves.append(Move(day=change.day, add=add, drop=drop, source=w.source, write=w))
        if len(adds) == 1 and len(drops) == 1:
            moves.append(Move(day=change.day, add=next(iter(adds.items())), drop=next(iter(drops.items())),
                              source="outside"))
        else:
            moves.extend(Move(day=change.day, add=item, drop=None, source="outside") for item in sorted(adds.items()))
            moves.extend(Move(day=change.day, add=None, drop=item, source="outside") for item in sorted(drops.items()))
    return moves


def held_through(move: Move, days: list[DayRoster]) -> Optional[str]:
    """The last stored day the added player was still on the team, counting on from the
    day he arrived (None for a drop)."""
    if move.add is None:
        return None
    last = move.day.nba_date
    for day in days:
        if day.scoring_period_id <= move.day.scoring_period_id:
            continue
        if move.add[0] not in day.players:
            break
        last = day.nba_date
    return last.isoformat()


# ------------------------------- the scoring request ------------------------------- #


Games = dict[int, list[tuple[date, dict[str, float]]]]     # NBA player id -> (game date, row line)


def _rate_parts(key: str) -> tuple[Optional[str], Optional[str]]:
    """A rate stat's makes and attempts, from the stat itself (cv_core.scoring_vocab)."""
    d = STATS.get(key)
    return (d.numerator, d.denominator) if d is not None and d.is_rate else (None, None)


def scoring_body(scoring: LeagueScoring) -> dict[str, Any]:
    """The league's scoring as the features service reads it: the weights a points league
    scores (counting stats, zeros left out, in the league's order) and the categories, a
    rate with its makes and attempts. A rate's makes and attempts come from the stat, as
    the backend's `StatLine.get` works it out from the key, so an older stored category
    without its `is_rate` flag is still a rate here."""
    weights = [[k, float(v)] for k, v in scoring.point_weights.items() if k in COUNTING_KEYS and v]
    categories = []
    for c in (scoring.categories or ()) if scoring.is_categories else ():
        numerator, denominator = (c.numerator, c.denominator) if c.numerator else _rate_parts(c.key)
        categories.append({"key": c.key, "higher_is_better": c.higher_is_better,
                           "numerator": numerator, "denominator": denominator})
    return {"format": "categories" if scoring.is_categories else "points", "point_weights": weights,
            "categories": categories}


def team_days_of(league: League) -> dict[int, list[DayRoster]]:
    team_days: dict[int, list[DayRoster]] = defaultdict(list)
    for day in league.days:
        team_days[day.provider_team_id].append(day)
    for days in team_days.values():
        days.sort(key=lambda d: d.scoring_period_id)
    return team_days


def active_days(move: Move, days: list[DayRoster]) -> list[date]:
    """The days the added player sat in an active slot on this team."""
    if move.add is None:
        return []
    pid = move.add[0]
    return sorted({d.nba_date for d in days if pid in d.players and d.players[pid][1] in ACTIVE_SLOT_IDS})


def ledger_request(league: League, moves: list[Move], *, games: Games, nba_ids: dict[int, int],
                   scoring: LeagueScoring, stats_through: Optional[date],
                   matchup_end: Callable[[DayRoster], Optional[date]]) -> dict[str, Any]:
    """The features service's request for one league's moves."""
    team_days = team_days_of(league)
    body_moves = []
    for move in moves:
        days = team_days[move.day.provider_team_id]
        end = matchup_end(move.day)
        body_moves.append({
            "day": move.day.nba_date.isoformat(),
            "matchup_end": end.isoformat() if end is not None else None,
            "add": None if move.add is None else {
                "player_id": nba_ids.get(move.add[0]),
                "active_days": [d.isoformat() for d in active_days(move, days)],
            },
            "drop": None if move.drop is None else {"player_id": nba_ids.get(move.drop[0])},
        })
    return {
        "scoring": scoring_body(scoring),
        "stats_through": stats_through.isoformat() if stats_through is not None else None,
        "games": [{"player_id": pid, "date": d.isoformat(), "line": line}
                  for pid, lines in sorted(games.items()) for d, line in lines],
        "moves": body_moves,
    }


def build_rows(league: League, moves: list[Move], windows: list[dict[str, Any]], *, nba_ids: dict[int, int],
               scoring: LeagueScoring) -> list[dict[str, Any]]:
    """The ledger's rows for one league, ready to insert: each move with its scored windows."""
    team_days = team_days_of(league)
    rows: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)
    for move, scored in zip(moves, windows, strict=True):
        day = move.day
        stored = dict(scored)
        days = team_days[day.provider_team_id]
        stored["held_through"] = held_through(move, days)
        # The team's last stored day this rebuild read: "still held" means held_through reached
        # it. Readers compare against this, not the newest snapshot, which can be a day ahead
        # of the ledger until the next rebuild succeeds.
        stored["through"] = days[-1].nba_date.isoformat()
        write = move.write
        rows.append({
            "provider": league.key.provider,
            "provider_league_id": league.key.provider_league_id,
            "season": league.key.season,
            "provider_team_id": day.provider_team_id,
            "team_name": day.team_name,
            "scoring_period_id": day.scoring_period_id,
            "nba_date": day.nba_date,
            "add_player_id": move.add[0] if move.add else None,
            "add_nba_id": nba_ids.get(move.add[0]) if move.add else None,
            "add_name": move.add[1] if move.add else None,
            "drop_player_id": move.drop[0] if move.drop else None,
            "drop_nba_id": nba_ids.get(move.drop[0]) if move.drop else None,
            "drop_name": move.drop[1] if move.drop else None,
            "paired": move.paired,
            "source": move.source,
            "team_id": write.team_id if write else league.cv_teams.get(day.provider_team_id),
            "roster_move_id": write.roster_move_id if write else None,
            "proposal_id": write.proposal_id if write else None,
            "forecast": write.forecast if write else None,
            "reason": write.reason if write else None,
            "format": "categories" if scoring.is_categories else "points",
            "windows": stored,
            "net_points": None if scoring.is_categories else stored["two_weeks"]["net"],
            "updated_at": now,
        })
    return rows


# ------------------------------- the features service ------------------------------- #


class LedgerScorer:
    """Asks the features service to score a league's moves."""

    def __init__(self, base_url: Optional[str], token: Optional[str]):
        self._base_url = (base_url or "").rstrip("/")
        self._token = token or ""

    @property
    def enabled(self) -> bool:
        return bool(self._base_url and self._token)

    def score(self, body: dict[str, Any], correlation_id: Optional[str] = None) -> list[dict[str, Any]]:
        headers = {"Authorization": f"Bearer {self._token}", "Accept": "application/json"}
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id
        started = time.monotonic()
        try:
            response = requests.post(f"{self._base_url}{FEATURES_LEDGER_PATH}", json=body, headers=headers,
                                     timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS))
        except requests.RequestException as exc:
            raise LedgerScoringFailed(f"features_{type(exc).__name__}") from exc
        if response.status_code != 200:
            raise LedgerScoringFailed(f"features_http_{response.status_code}: {response.text[:200]}")
        try:
            answer = response.json()
        except ValueError as exc:
            raise LedgerScoringFailed("features_malformed_response") from exc
        moves = answer.get("moves") if isinstance(answer, dict) else None
        if not isinstance(moves, list) or len(moves) != len(body["moves"]):
            raise LedgerScoringFailed("features_malformed_response")
        log.info("features_ledger_scored", moves=len(moves), games=len(body["games"]),
                 service_ms=answer.get("ms"), ms=round((time.monotonic() - started) * 1000, 1))
        return moves


def ledger_scorer_from_settings(settings: Any = default_settings) -> LedgerScorer:
    token = getattr(settings, "features_token", None)
    return LedgerScorer(
        getattr(settings, "features_server_endpoint", None),
        token.get_secret_value() if token is not None else None,
    )


# ------------------------------- loading ------------------------------- #


def active_leagues(today: date, days: int = ACTIVE_LEAGUE_DAYS) -> list[LeagueKey]:
    """Leagues with a stored snapshot in the last `days` days."""
    query = (
        LineupSnapshot.select(LineupSnapshot.provider, LineupSnapshot.provider_league_id, LineupSnapshot.season)
        .where(LineupSnapshot.nba_date >= today - timedelta(days=days))
        .distinct()
    )
    return sorted(LeagueKey(p, str(lid), int(s)) for p, lid, s in query.tuples())


def _league_rows(key: LeagueKey):
    return (
        (LineupSnapshot.provider == key.provider)
        & (LineupSnapshot.provider_league_id == key.provider_league_id)
        & (LineupSnapshot.season == key.season)
    )


def load_days(key: LeagueKey) -> list[DayRoster]:
    headers = list(LineupSnapshot.select().where(_league_rows(key)))
    players: dict[int, dict[int, tuple[str, int]]] = {h.id: {} for h in headers}
    if headers:
        query = (
            LineupSnapshotPlayer.select(LineupSnapshotPlayer.snapshot, LineupSnapshotPlayer.player_id,
                                        LineupSnapshotPlayer.player_name, LineupSnapshotPlayer.lineup_slot_id)
            .join(LineupSnapshot)
            .where(_league_rows(key))
        )
        for snapshot_id, player_id, name, slot_id in query.tuples():
            players[snapshot_id][int(player_id)] = (name, int(slot_id))
    return [
        DayRoster(
            provider_team_id=h.provider_team_id, team_name=h.team_name, scoring_period_id=h.scoring_period_id,
            nba_date=h.nba_date, matchup_period_id=h.matchup_period_id, players=players[h.id],
        )
        for h in headers
    ]


def _info(raw: Optional[str]) -> dict[str, Any]:
    try:
        info = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}
    return info if isinstance(info, dict) else {}


def _teams() -> list[tuple[int, Optional[str], Optional[int]]]:
    """Every saved team: (usr.teams id, league_info, usr.leagues id), by id."""
    cursor = db.execute_sql("SELECT team_id, league_info, league_id FROM usr.teams ORDER BY team_id")
    return [(int(t), info, int(lid) if lid is not None else None) for t, info, lid in cursor.fetchall()]


def cv_teams_in(key: LeagueKey, days: list[DayRoster], teams: Optional[list] = None) -> dict[int, int]:
    """The league's Court Vision teams, by provider team id: the id the team learned from
    ESPN, else the stored days' team of the same name. A provider team two users both
    saved goes to the lower usr.teams id."""
    newest_by_name: dict[str, int] = {}
    for day in sorted(days, key=lambda d: d.scoring_period_id):
        newest_by_name[day.team_name.strip()] = day.provider_team_id
    found: dict[int, int] = {}
    for team_id, raw, _league_id in teams if teams is not None else _teams():
        info = _info(raw)
        if (info.get("provider") or "espn") != key.provider:
            continue
        if str(info.get("league_id")) != key.provider_league_id or str(info.get("year")) != str(key.season):
            continue
        provider_team_id = info.get("espn_team_id")
        if provider_team_id is None:
            provider_team_id = newest_by_name.get(str(info.get("team_name") or "").strip())
        if provider_team_id is not None:
            found.setdefault(int(provider_team_id), team_id)
    return found


def _player_ids(moves: Any, action: str) -> frozenset[int]:
    out = set()
    for m in moves or []:
        if isinstance(m, dict) and m.get("action") == action and m.get("player_id") is not None:
            try:
                out.add(int(m["player_id"]))
            except (TypeError, ValueError):
                continue
    return frozenset(out)


def _json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


def load_writes(cv_teams: dict[int, int], days: list[DayRoster]) -> list[CvWrite]:
    """Court Vision's add/drops on the league's teams that went through, each with who made
    it: a stream lane's pickup, a scheduled pickup, a Dime proposal the user sent (as a write
    or as a scheduled pickup), or the user's own from the desk.

    Only this season's: a saved team keeps its id (and its audit rows) when it rolls into a
    new season, and scoring periods restart at 1, so a write is kept only when its own date
    falls within `SEASON_MARGIN_DAYS` of the league's stored days."""
    provider_of = {team_id: provider_team_id for provider_team_id, team_id in cv_teams.items()}
    if not provider_of or not days:
        return []
    since = min(d.nba_date for d in days) - timedelta(days=SEASON_MARGIN_DAYS)
    until = max(d.nba_date for d in days) + timedelta(days=SEASON_MARGIN_DAYS)
    cursor = db.execute_sql(
        "SELECT id, team_id, scoring_period_id, source, moves FROM usr.roster_moves"
        " WHERE kind = 'transaction' AND status = ANY(%s) AND team_id = ANY(%s)"
        " AND scoring_period_id IS NOT NULL AND nba_date BETWEEN %s AND %s",
        (list(WRITTEN), sorted(provider_of), since, until),
    )
    rows = [SimpleNamespace(id=int(i), team_id=int(t), scoring_period_id=int(sp), source=src, moves=_json(mv))
            for i, t, sp, src, mv in cursor.fetchall()]
    if not rows:
        return []
    ids = [r.id for r in rows]
    # read straight off the table: this platform no longer has the pickups model (the backend runs them)
    cursor = db.execute_sql(
        "SELECT id, audit_id, lane_id FROM usr.scheduled_pickups WHERE audit_id = ANY(%s) ORDER BY id", (ids,),
    )
    pickups = {int(audit_id): SimpleNamespace(id=int(pid), lane_id=lane_id)
               for pid, audit_id, lane_id in cursor.fetchall()}
    pickup_ids = [p.id for p in pickups.values()]
    cursor = db.execute_sql(
        "SELECT id, audit_id, pickup_id, projection, reason FROM usr.ai_proposals"
        " WHERE state = 'sent' AND (audit_id = ANY(%s) OR pickup_id = ANY(%s)) ORDER BY id",
        (ids, pickup_ids),
    )
    proposals_by_audit: dict[int, Any] = {}
    proposals_by_pickup: dict[int, Any] = {}
    for pid, audit_id, pickup_id, projection, reason in cursor.fetchall():
        p = SimpleNamespace(id=int(pid), projection=_json(projection), reason=reason)
        if audit_id is not None:
            proposals_by_audit[int(audit_id)] = p
        if pickup_id is not None:
            proposals_by_pickup[int(pickup_id)] = p

    writes: list[CvWrite] = []
    for r in rows:
        pickup = pickups.get(r.id)
        proposal = proposals_by_audit.get(r.id) or (proposals_by_pickup.get(pickup.id) if pickup else None)
        if proposal is not None or r.source == "autopilot":
            # A chip the user sent, or a move Dime sent itself (backend services/ai/acting.py)
            source = "dime"
        elif pickup is not None:
            source = "lane" if pickup.lane_id is not None else "scheduled"
        elif r.source in ("scheduled", "daily_actions"):
            # A scheduled pickup's write without its row, or Daily actions at Act filling an open spot:
            # Court Vision's own timed writes
            source = "scheduled"
        else:
            source = "you"
        writes.append(CvWrite(
            roster_move_id=r.id, team_id=r.team_id, provider_team_id=provider_of[r.team_id],
            scoring_period_id=r.scoring_period_id, source=source,
            adds=_player_ids(r.moves, "add"), drops=_player_ids(r.moves, "drop"),
            proposal_id=proposal.id if proposal else None,
            forecast=proposal.projection if proposal else None,
            reason=proposal.reason if proposal else None,
        ))
    return writes


def nba_ids_by_espn_id(espn_ids: list[int]) -> dict[int, int]:
    """Map ESPN player id -> NBA player id (nba.players.espn_id)."""
    if not espn_ids:
        return {}
    cursor = db.execute_sql("SELECT espn_id, id FROM nba.players WHERE espn_id = ANY(%s)", (sorted(set(espn_ids)),))
    return {int(e): int(i) for e, i in cursor.fetchall()}


def load_games(nba_ids: Iterable[int], start: date, end: date) -> Games:
    """Each player's game lines in [start, end], the fantasy season types, by date."""
    ids = sorted(set(nba_ids))
    games: Games = defaultdict(list)
    if not ids:
        return games
    query = (
        PlayerGameStats.select()
        .where(PlayerGameStats.player.in_(ids) & PlayerGameStats.game_date.between(start, end)
               & PlayerGameStats.for_fantasy())
        .order_by(PlayerGameStats.game_date)
    )
    for row in query:
        games[row.player_id].append((row.game_date, {k: float(getattr(row, k, 0) or 0) for k in ROW_KEYS}))
    return games


def stats_through(start: date) -> Optional[date]:
    """The last day with box scores, from `start` on (None before the first)."""
    return (
        PlayerGameStats.select(fn.MAX(PlayerGameStats.game_date))
        .where((PlayerGameStats.game_date >= start) & PlayerGameStats.for_fantasy())
        .scalar()
    )


def _league_row(league_id: int) -> Optional[SimpleNamespace]:
    cursor = db.execute_sql(
        "SELECT scoring_type, categories, point_weights, category_win_mode, settings_synced_at, matchup_periods"
        " FROM usr.leagues WHERE id = %s",
        (league_id,),
    )
    row = cursor.fetchone()
    if row is None:
        return None
    scoring_type, categories, weights, mode, synced, periods = row
    return SimpleNamespace(scoring_type=scoring_type, categories=_json(categories), point_weights=_json(weights),
                           category_win_mode=mode, settings_synced_at=synced, matchup_periods=_json(periods))


def league_of(cv_teams: dict[int, int], teams: list[tuple[int, Optional[str], Optional[int]]]
              ) -> Optional[SimpleNamespace]:
    """The league's stored settings, from the first saved team linked to it."""
    league_ids = {team_id: league_id for team_id, _, league_id in teams}
    for team_id in sorted(cv_teams.values()):
        league_id = league_ids.get(team_id)
        if league_id is not None:
            row = _league_row(league_id)
            if row is not None:
                return row
    return None


def league_scoring(league: Optional[SimpleNamespace]) -> LeagueScoring:
    """The league's own scoring. Never a team's `scoring_preview`: the rows are shared by every
    team in the league, so one user's display override must not decide how everyone's moves are
    scored."""
    return resolve_league_scoring(league)


def matchup_end_resolver(league: Optional[SimpleNamespace]) -> Callable[[DayRoster], Optional[date]]:
    """A day's matchup's last day: the league's own matchup periods, else the calendar's week."""
    periods = league.matchup_periods if league is not None and league.matchup_periods else None
    cache: dict[tuple[Optional[int], date], Optional[date]] = {}

    def resolve(day: DayRoster) -> Optional[date]:
        key = (day.matchup_period_id, day.nba_date)
        if key not in cache:
            end: Optional[date] = None
            try:
                if periods and day.matchup_period_id:
                    dates = schedule_service.get_espn_matchup_dates(periods, day.matchup_period_id)
                    if dates and dates[0] <= day.nba_date <= dates[1]:
                        end = dates[1]
                if end is None:
                    week = schedule_service.get_current_matchup(day.nba_date)
                    end = week["end_date"] if week else None
            except FileNotFoundError:
                end = None
            cache[key] = end
        return cache[key]

    return resolve


# ------------------------------- the rebuild ------------------------------- #


@dataclass(frozen=True)
class LeagueRebuild:
    key: LeagueKey
    days: int
    moves: int
    by_source: dict[str, int]


def replace_rows(key: LeagueKey, rows: list[dict[str, Any]]) -> None:
    with db.atomic():
        MoveOutcome.delete().where(
            (MoveOutcome.provider == key.provider)
            & (MoveOutcome.provider_league_id == key.provider_league_id)
            & (MoveOutcome.season == key.season)
        ).execute()
        for i in range(0, len(rows), 500):
            MoveOutcome.insert_many(rows[i:i + 500]).execute()


def rebuild_league(key: LeagueKey, scorer: LedgerScorer, correlation_id: Optional[str] = None) -> LeagueRebuild:
    """Read the league's stored days, find every move, have the features service score them,
    and replace the league's rows."""
    days = load_days(key)
    teams = _teams()
    cv_teams = cv_teams_in(key, days, teams)
    league = League(key=key, days=days, cv_teams=cv_teams, writes=load_writes(cv_teams, days))
    moves = attribute(detect_changes(days), league.writes)
    espn_ids = {p[0] for m in moves for p in (m.add, m.drop) if p is not None}
    nba_ids = nba_ids_by_espn_id(sorted(espn_ids))
    rows: list[dict[str, Any]] = []
    if moves:
        settings_row = league_of(cv_teams, teams)
        scoring = league_scoring(settings_row)
        first = min(m.day.nba_date for m in moves)
        last = max(m.day.nba_date for m in moves) + timedelta(days=TWO_WEEKS + 7)
        body = ledger_request(
            league, moves, games=load_games(nba_ids.values(), first, last), nba_ids=nba_ids, scoring=scoring,
            stats_through=stats_through(first), matchup_end=matchup_end_resolver(settings_row),
        )
        windows = scorer.score(body, correlation_id)
        rows = build_rows(league, moves, windows, nba_ids=nba_ids, scoring=scoring)
    replace_rows(key, rows)
    by_source: dict[str, int] = defaultdict(int)
    for m in moves:
        by_source[m.source] += 1
    log.info("move_ledger_league_rebuilt", provider=key.provider, league=key.provider_league_id,
             season=key.season, days=len(days), moves=len(moves), by_source=dict(by_source))
    return LeagueRebuild(key=key, days=len(days), moves=len(moves), by_source=dict(by_source))
