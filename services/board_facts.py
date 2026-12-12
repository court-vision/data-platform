"""
The standard boards' facts, read here and valued on the features service ("Facts in Python,
processing in Rust", step 3a).

The two standard boards (points and 9-cat, twelve teams, thirteen rounds, ESPN's default playoff
weeks) are valued by the features service's `fantasy` crate (`POST /v1/boards/daily` and
`/v1/boards/standard`). This module reads what they are valued on, all of it facts this platform
writes, and lays it out as the service's request:

- the preseason projection (`nba.player_projections`, source `cv`, the newest snapshot), with each
  player's team in his last qualifying season (gp >= 10, walked back past a season he missed);
- in the regular season, this season's totals (each player's newest `nba.player_season_stats` row),
  and the morning's live projection: the newest `cv_live` (or the analyst's `cv_live_shadow`) no
  older than two days, each row's line, team and timeline as stored;
- where each player plays now (`nba.player_profiles`);
- the season's calendar (cv-core) and the standard league's scoring (cv-core's vocabulary).

The live rows are the stored ones rather than the pricing engine's state: the daily boards are
built in the same call that stores the morning, before the engine reruns on it. The service does
the rest (the blend with this season's games, the games left, the valuation); nothing here values.

Also read here, for the rows the pipelines store beside each place: today's injury flag
(`nba.player_injuries`, the board's vocabulary) and the newest box score the season lines read.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, Mapping, Optional

from cv_core import season_calendar
from cv_core.nba_calendar import nba_date_et
from cv_core.season import previous_season

from core.settings import settings as default_settings
from db.base import db
from db.models.nba.player_injuries import PlayerInjury
from services import schedule_service
from utils.stat_vocab import DEFAULT_CATEGORIES, DEFAULT_POINT_WEIGHTS, STATS

PROJECTION_SOURCE = "cv"
LIVE_SOURCE = "cv_live"
SHADOW_SOURCE = "cv_live_shadow"
# How old a live projection may be and still price a board (the backend's `live_projection.FRESH_DAYS`)
FRESH_DAYS = 2
# A season's row counts as a player's last qualifying one with this many games
BASELINE_MIN_GP = 10
# The stats a stored line carries
ROW_KEYS = ("pts", "reb", "ast", "stl", "blk", "tov", "fgm", "fga", "fg3m", "fg3a", "ftm", "fta", "min")
_COLUMNS = ", ".join(ROW_KEYS)

# nba.player_injuries' statuses in the board's vocabulary; Probable and Available play
_LIVE_TO_BOARD: dict[str, Optional[str]] = {
    "out": "OUT",
    "doubtful": "DOUBTFUL",
    "questionable": "QUESTIONABLE",
    "day-to-day": "DAY_TO_DAY",
    "probable": None,
    "available": None,
}


@dataclass(frozen=True)
class DailyFacts:
    """One morning's request for the daily boards, and what is stored beside them."""

    request: dict[str, Any]
    season: str
    in_season: bool
    season_as_of: Optional[date] = None
    injuries: dict[int, str] = field(default_factory=dict)


def scoring(playoff_weight: Optional[float] = None) -> dict[str, Any]:
    """The standard league's scoring: ESPN's default points weights in cv-core's order (the order
    they are added in) and the standard nine categories, a rate with its makes and attempts."""
    categories = []
    for key in DEFAULT_CATEGORIES:
        d = STATS[key]
        categories.append({
            "key": key, "higher_is_better": d.higher_is_better,
            "numerator": d.numerator if d.is_rate else None,
            "denominator": d.denominator if d.is_rate else None,
        })
    out: dict[str, Any] = {
        "weights": [[key, float(weight)] for key, weight in DEFAULT_POINT_WEIGHTS.items()],
        "categories": categories,
    }
    if playoff_weight is not None:
        out["playoff_weight"] = float(playoff_weight)
    return out


def calendar(season: str) -> list[dict[str, Any]]:
    """The season's fantasy weeks, each day with the teams that play on it. Empty when the season's
    calendar is not in cv-core: the boards then count plain games."""
    try:
        weeks = list(season_calendar.iter_weeks(season))
    except FileNotFoundError:
        return []
    out = []
    for w in weeks:
        games: Mapping[str, Mapping] = w["games"] or {}
        days = []
        for day in range(int(w["game_span"])):
            key = str(day)
            days.append(sorted(str(team) for team, played in games.items()
                               if played and (played.get(key) or played.get(day))))
        out.append({"number": int(w["matchup_number"]), "start": w["start_date"].isoformat(), "days": days})
    return out


def board_status(status: Optional[str]) -> Optional[str]:
    """A report's status in the board's vocabulary; None for a player who plays."""
    if not status:
        return None
    key = str(status).strip().lower()
    if key in _LIVE_TO_BOARD:
        return _LIVE_TO_BOARD[key]
    return str(status).strip().upper().replace(" ", "_") or None


def _number(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _line(row: Mapping[str, Any]) -> dict[str, float]:
    return {key: _number(row.get(key)) for key in ROW_KEYS}


def _rate(raw: Mapping, key: str) -> Optional[float]:
    value = raw.get(key)
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _rows(sql: str, params: tuple) -> list[dict[str, Any]]:
    cursor = db.execute_sql(sql, params)
    names = [c[0] for c in cursor.description]
    return [dict(zip(names, values)) for values in cursor.fetchall()]


def _newest(season: str, source: str, *, since: Optional[date] = None, until: Optional[date] = None) -> Optional[date]:
    where, params = ["season = %s", "source = %s"], [season, source]
    if since is not None:
        where.append("as_of_date >= %s")
        params.append(since)
    if until is not None:
        where.append("as_of_date <= %s")
        params.append(until)
    row = db.execute_sql(
        f"SELECT MAX(as_of_date) FROM nba.player_projections WHERE {' AND '.join(where)}", tuple(params)
    ).fetchone()
    return row[0] if row else None


def projection_rows(season: str) -> list[dict[str, Any]]:
    """The newest preseason projection, each player with his last qualifying season's team."""
    as_of = _newest(season, PROJECTION_SOURCE)
    if as_of is None:
        return []
    rows = _rows(
        f"SELECT player_id, projected_gp, raw, {_COLUMNS} FROM nba.player_projections "
        "WHERE season = %s AND source = %s AND as_of_date = %s ORDER BY player_id",
        (season, PROJECTION_SOURCE, as_of),
    )
    teams = {
        r["player_id"]: r["team_id"]
        for r in _rows(
            "SELECT DISTINCT ON (player_id) player_id, team_id FROM nba.player_season_stats "
            "WHERE gp >= %s AND season <= %s ORDER BY player_id, season DESC, as_of_date DESC",
            (BASELINE_MIN_GP, previous_season(season)),
        )
    }
    out = []
    for r in rows:
        raw = r["raw"] if isinstance(r.get("raw"), Mapping) else {}
        out.append({
            "player_id": int(r["player_id"]), "line": _line(r),
            "projected_gp": int(r["projected_gp"]) if r["projected_gp"] is not None else None,
            "dd_rate": _rate(raw, "dd_rate"), "td_rate": _rate(raw, "td_rate"),
            "team": teams.get(r["player_id"]),
        })
    return out


def season_rows(season: str) -> tuple[Optional[date], list[dict[str, Any]]]:
    """Each player's newest row of this season, as totals, and the newest of their dates."""
    rows = _rows(
        f"SELECT DISTINCT ON (player_id) player_id, team_id, gp, fpts, as_of_date, {_COLUMNS} "
        "FROM nba.player_season_stats WHERE season = %s ORDER BY player_id, as_of_date DESC",
        (season,),
    )
    as_of: Optional[date] = None
    out = []
    for r in rows:
        gp = int(r["gp"] or 0)
        if gp < 1:
            continue
        as_of = r["as_of_date"] if as_of is None or r["as_of_date"] > as_of else as_of
        out.append({"player_id": int(r["player_id"]), "gp": gp, "totals": _line(r),
                    "fpts": _number(r["fpts"]), "team": r["team_id"]})
    return as_of, out


def live_rows(season: str, day: date, source: str) -> Optional[dict[str, Any]]:
    """The newest live projection a board counting from `day` may read, as stored; None with none."""
    as_of = _newest(season, source, since=day - timedelta(days=FRESH_DAYS), until=day)
    if as_of is None:
        return None
    rows = _rows(
        f"SELECT player_id, raw, {_COLUMNS} FROM nba.player_projections "
        "WHERE season = %s AND source = %s AND as_of_date = %s ORDER BY player_id",
        (season, source, as_of),
    )
    out = []
    for r in rows:
        raw = r["raw"] if isinstance(r.get("raw"), Mapping) else {}
        out.append({"player_id": int(r["player_id"]), "team": str(raw["team"]) if raw.get("team") else None,
                    "line": _line(r), "timeline": raw.get("timeline") or []})
    return {"as_of": as_of.isoformat(), "rows": out} if out else None


def current_teams() -> dict[str, str]:
    """Where each player plays now."""
    return {str(r["player_id"]): r["team_id"]
            for r in _rows("SELECT player_id, team_id FROM nba.player_profiles WHERE team_id IS NOT NULL", ())}


def injuries(as_of: date) -> dict[int, str]:
    """Today's flag per player in the board's vocabulary: the newest current report of every player
    who isn't cleared to play."""
    out: dict[int, str] = {}
    for report in PlayerInjury.get_injured_players(as_of):
        status = board_status(report.status)
        if status is not None:
            out[int(report.player_id)] = status
    return out


def _in_season(season: str, today: date) -> bool:
    try:
        bounds = schedule_service.get_season_bounds(season)
    except (FileNotFoundError, ValueError):
        return False
    return bounds.opening_night <= today <= bounds.regular_season_end


def read_daily(shadow: bool = False, settings: Any = default_settings,
               today: Optional[date] = None) -> Optional[DailyFacts]:
    """This morning's facts for both standard boards, as the features service's request. None
    without a preseason projection of Court Vision's own: the backend's board then answers (it
    falls back to ESPN's). `shadow` prices them on the analyst's second projection."""
    season = settings.nba_season
    projections = projection_rows(season)
    if not projections:
        return None
    today = today or schedule_service.get_nba_today()
    in_season = _in_season(season, today)
    weeks = calendar(season)
    season_as_of, seasons = season_rows(season) if in_season else (None, [])
    live = live_rows(season, today, SHADOW_SOURCE if shadow else LIVE_SOURCE) if (in_season and weeks) else None
    request = {
        "season": season, "today": today.isoformat(), "in_season": in_season, "calendar": weeks,
        "scoring": scoring(), "projections": projections, "season_rows": seasons,
        "current_team": current_teams(), "live": live,
    }
    return DailyFacts(request=request, season=season, in_season=in_season, season_as_of=season_as_of,
                      injuries=injuries(nba_date_et()) if in_season else {})


def standard_request(players: list[dict], settings: Any = default_settings) -> dict[str, Any]:
    """The projections editor's pool as the features service's request: the season's calendar and
    the standard league's scoring beside the players as the editor sends them."""
    return {"calendar": calendar(settings.nba_season), "scoring": scoring(), "players": list(players)}
