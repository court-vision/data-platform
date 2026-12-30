"""
The NFL's facts, from the sources' rows to ours (schema `nfl`, backend migration 0115).

Two sources, and neither needs the proxy or a sign-in:

- **nflverse** (github.com/nflverse/nflverse-data, CC-BY 4.0): what happened. Every player's and team's line
  of a week, snaps, scores, betting lines, rosters, depth charts, and the injury and practice reports.
- **ESPN's fantasy API**: who a player is in ESPN's words, his status now, the schedule with ESPN's game ids,
  and ESPN's own projected line for each week.

Everything here is pure: a source's rows in, rows shaped like the tables out. The pipelines
(`pipelines/nfl_week.py`, `pipelines/nfl_stats.py`) store them and `scripts/nfl_history.py` writes them to
files, so what the model is fitted on is made by the code that feeds it.

A player is his ESPN id everywhere, and a defense is `-16000 - its ESPN team id`. A week is ESPN's scoring
period (1 to 18), so only the regular season is here. Teams go by ESPN's code of today: nflverse's `WAS` is
`WSH`, and the Rams, Chargers and Raiders keep one code through their moves.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo

from cv_core.sports.nfl import DEFENSE, NFL, STATS
from cv_core.sports.nfl import defense_id as espn_defense_id
from cv_core.transformers import normalize_name

Row = Mapping[str, Any]
#: A player in a season's week, or a team in one (the first part is an ESPN id or a team's code)
Key = tuple[Any, int, int]
#: ESPN's projections: a player's team that week, his position, and the line
Lines = Mapping[Key, tuple[Optional[str], str, Mapping[str, float]]]

EASTERN = ZoneInfo("America/New_York")
WEEKS = 18
#: The Eastern hour a game is put at until its own is known: most of a week's games kick off then
NO_TIME_YET = "13:00"

# ---------------------------------------------------------------- words

ESPN_TEAMS: dict[int, str] = {team_id: code for team_id, code in NFL.pro_teams.items() if team_id}
ESPN_TEAM_IDS: dict[str, int] = {code: team_id for team_id, code in ESPN_TEAMS.items()}
#: nflverse's code, where it is not ESPN's: a spelling, or where a team played before it moved
NFLVERSE_TEAMS: dict[str, str] = {
    "LA": "LAR", "STL": "LAR", "SL": "LAR", "SD": "LAC", "OAK": "LV", "WAS": "WSH",
    "ARZ": "ARI", "BLT": "BAL", "CLV": "CLE", "HST": "HOU", "JAC": "JAX",
}
#: ESPN's defaultPositionId, of the positions a fantasy lineup seats
ESPN_POSITIONS: dict[int, str] = {i: p for i, p in NFL.positions.items() if p in ("QB", "RB", "WR", "TE", "K", DEFENSE)}
#: nflverse's word for the same positions
POSITIONS: dict[str, str] = {"QB": "QB", "RB": "RB", "FB": "RB", "HB": "RB", "WR": "WR", "TE": "TE", "K": "K"}

#: A line's keys (cv_core.sports.nfl's) -> the columns of nflverse's weekly line that add up to each
NFLVERSE_STATS: dict[str, tuple[str, ...]] = {
    "pass_att": ("attempts",), "pass_cmp": ("completions",), "pass_yds": ("passing_yards",), "pass_td": ("passing_tds",),
    "pass_2pt": ("passing_2pt_conversions",), "pass_int": ("passing_interceptions",), "sacked": ("sacks_suffered",),
    "rush_att": ("carries",), "rush_yds": ("rushing_yards",), "rush_td": ("rushing_tds",), "rush_2pt": ("rushing_2pt_conversions",),
    "rec_yds": ("receiving_yards",), "rec_td": ("receiving_tds",), "rec_2pt": ("receiving_2pt_conversions",),
    "rec": ("receptions",), "targets": ("targets",),
    "fum_lost": ("fumbles_lost_total",), "fum_td": ("fumble_recovery_tds",), "ret_td": ("special_teams_tds",),
    "ret_yds": ("kickoff_return_yards", "punt_return_yards"),
    "fg_0_39": ("fg_made_0_19", "fg_made_20_29", "fg_made_30_39"), "fg_40_49": ("fg_made_40_49",),
    "fg_50": ("fg_made_50_59", "fg_made_60_"), "pat": ("pat_made",),
}
#: Tries less makes: ESPN counts a blocked kick as a miss, and nflverse has a column of its own for it
NFLVERSE_MISSES: dict[str, tuple[str, str]] = {"fg_miss": ("fg_att", "fg_made"), "pat_miss": ("pat_att", "pat_made")}
NFLVERSE_DEFENSE_STATS: dict[str, tuple[str, ...]] = {
    "def_sack": ("def_sacks",), "def_int": ("def_interceptions",), "def_fum_rec": ("fumble_recovery_opp",),
    "def_ff": ("def_fumbles_forced",),
    "def_block": ("def_punt_blocks", "def_pat_blocks", "def_fg_blocks"), "def_safety": ("def_safeties",),
}
#: The offense's positions: a touchdown one of them scores on his own side's fumble is not the defense's
_OFFENSE = {"QB", "RB", "FB", "HB", "WR", "TE", "OT", "T", "OG", "G", "C", "OL"}


def _espn_ids(keys: Iterable[str]) -> dict[str, tuple[int, ...]]:
    """The ESPN stat ids that add up to each key. cv-core names the one id a key has; three have none, or more."""
    more = {"ret_td": (101, 102), "ret_yds": (114, 115), "def_td": (105,)}
    return {key: more[key] if key in more else (STATS[key].espn_id or 0,) for key in keys}


#: A line's keys -> the ESPN stat ids that add up to each
ESPN_STATS = _espn_ids([*NFLVERSE_STATS, *NFLVERSE_MISSES])
ESPN_DEFENSE_STATS = _espn_ids([*NFLVERSE_DEFENSE_STATS, "def_td", "pts_allowed", "yds_allowed"])

#: The columns read of each nflverse file
STATS_COLUMNS = tuple(dict.fromkeys(
    ["player_id", "season", "week", "season_type", "team", "opponent_team", "position"]
    + [c for columns in NFLVERSE_STATS.values() for c in columns] + [c for pair in NFLVERSE_MISSES.values() for c in pair]))
TEAM_COLUMNS = tuple(dict.fromkeys(
    ["season", "week", "season_type", "team", "passing_yards", "rushing_yards", "sack_yards_lost",
     "def_tds", "fumble_recovery_tds", "special_teams_tds"]
    + [c for columns in NFLVERSE_DEFENSE_STATS.values() for c in columns]))
SNAP_COLUMNS = ("season", "week", "game_type", "pfr_player_id", "team", "position", "offense_snaps", "offense_pct", "st_snaps")
ROSTER_COLUMNS = ("season", "week", "game_type", "team", "position", "status", "gsis_id", "espn_id", "yahoo_id", "full_name")
INJURY_COLUMNS = ("season", "week", "game_type", "gsis_id", "report_status", "practice_status",
                  "report_primary_injury", "practice_primary_injury")
GAME_COLUMNS = ("season", "week", "game_type", "gameday", "gametime", "home_team", "away_team", "home_score", "away_score", "espn",
                "spread_line", "total_line", "roof", "home_qb_id", "away_qb_id")
PLAYER_COLUMNS = ("gsis_id", "pfr_id", "espn_id", "display_name", "position", "birth_date", "rookie_season", "draft_pick", "headshot")
#: Until 2024 a depth chart is the week's; since 2025 it is a day's, every day of the year
WEEKLY_CHART_COLUMNS = ("season", "week", "game_type", "gsis_id", "position", "depth_position", "depth_team")
DAILY_CHART_COLUMNS = ("dt", "team", "gsis_id", "pos_abb", "pos_rank")
DAILY_CHARTS_FROM = 2025

_NOT_OFFENSE = {"KR", "PR", "KOR", "PK/KO", "H", "LS", "P"}
_CHART_POSITIONS = {"QB", "RB", "FB", "WR", "TE", "PK"}
_REPORTS = {"Questionable", "Doubtful", "Out", "Probable"}
_PRACTICES = {"Full": "full", "Limi": "limited", "Did ": "none", "Out ": "none"}
#: Which of a player's roster rows in one week speaks for it, where he has more than one
_ROSTER_ORDER = {"ACT": 0, "INA": 1, "RES": 2}


def team_code(nflverse: Optional[str]) -> Optional[str]:
    return NFLVERSE_TEAMS.get(nflverse, nflverse) if nflverse else None


def defense_id(team: str) -> int:
    return espn_defense_id(ESPN_TEAM_IDS[team])


def number(value: Any) -> Optional[float]:
    """A source's number: nflverse writes an unknown one as nothing, `NA` or `nan`."""
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out else None


def whole(value: Any) -> Optional[int]:
    out = number(value)
    return None if out is None else int(out)


def _text(value: Any) -> Optional[str]:
    text = str(value).strip() if value is not None else ""
    return text if text and text not in ("NA", "nan") else None


def _trim(value: float) -> float | int:
    rounded = round(value, 3)
    return int(rounded) if rounded == int(rounded) else rounded


def _regular(row: Row, column: str = "game_type") -> bool:
    return row.get(column) == "REG"


def _week(row: Row) -> tuple[int, int]:
    return int(row["season"]), int(row["week"])


# ---------------------------------------------------------------- players

class Ids:
    """Every way the sources name a player, to his ESPN id."""

    def __init__(self) -> None:
        self.by_gsis: dict[str, int] = {}
        self.by_pfr: dict[str, int] = {}

    @classmethod
    def of(cls, players: Iterable[Row], rosters: Iterable[Row] = ()) -> "Ids":
        ids = cls()
        for row in players:
            gsis, pfr, espn = _text(row.get("gsis_id")), _text(row.get("pfr_id")), whole(row.get("espn_id"))
            if espn is None:
                continue
            if gsis:
                ids.by_gsis[gsis] = espn
            if pfr:
                ids.by_pfr[pfr] = espn
        # a rookie can be on a roster, ESPN id and all, before the players' file has his
        taken = set(ids.by_gsis.values())
        for row in rosters:
            gsis, espn = _text(row.get("gsis_id")), whole(row.get("espn_id"))
            if gsis and espn is not None and gsis not in ids.by_gsis and espn not in taken:
                ids.by_gsis[gsis] = espn
                taken.add(espn)
        return ids


def players_from_nflverse(players: Iterable[Row], rosters: Iterable[Row], ids: Ids) -> list[dict]:
    """Who a player is, of everybody at a position that a lineup seats: ids, birth, draft. The players' file
    says it for all of them, the season's rosters for one it hasn't got yet, and Yahoo's id is only on a roster."""
    roster: dict[int, Row] = {}
    for row in rosters:
        espn = ids.by_gsis.get(row.get("gsis_id") or "")
        if espn is not None:
            kept = roster.get(espn)
            if kept is None or _week(row) >= _week(kept):
                roster[espn] = row
    out: dict[int, dict] = {}
    for row in players:
        gsis = _text(row.get("gsis_id"))
        espn = ids.by_gsis.get(gsis or "")
        if gsis is None or espn is None:
            continue
        on = roster.get(espn)
        position = POSITIONS.get(row.get("position") or "") or POSITIONS.get((on or {}).get("position") or "")
        name = _text(row.get("display_name"))
        if position is None or name is None:
            continue
        out[espn] = _player(espn, name, position, gsis_id=gsis, yahoo_id=_yahoo(on), birth_date=_text(row.get("birth_date")),
                            rookie_season=whole(row.get("rookie_season")), draft_pick=whole(row.get("draft_pick")),
                            headshot_url=_text(row.get("headshot")))
    for espn, row in roster.items():
        position, name = POSITIONS.get(row.get("position") or ""), _text(row.get("full_name"))
        if espn not in out and position and name:
            out[espn] = _player(espn, name, position, gsis_id=row["gsis_id"], yahoo_id=_yahoo(row))
    return list(out.values())


def _yahoo(row: Optional[Row]) -> Optional[str]:
    yahoo = whole(row.get("yahoo_id")) if row else None
    return None if yahoo is None else str(yahoo)


def _player(player_id: int, name: str, position: str, **facts: Any) -> dict:
    empty = dict.fromkeys(("gsis_id", "yahoo_id", "team", "birth_date", "rookie_season", "draft_pick", "injury_status", "headshot_url"))
    return {"id": player_id, "name": name, "name_normalized": normalize_name(name), "position": position, **empty, **facts}


def players_from_espn(players: Iterable[Row]) -> list[dict]:
    """Who ESPN lists, where he plays and how he is: the only word on a player's team and status today."""
    out = []
    for player in players:
        position, name = ESPN_POSITIONS.get(player.get("defaultPositionId") or 0), _text(player.get("fullName"))
        if position is None or name is None or player.get("id") is None:
            continue
        out.append(_player(int(player["id"]), name, position, team=ESPN_TEAMS.get(player.get("proTeamId") or 0),
                           injury_status=_text(player.get("injuryStatus"))))
    return out


def defenses(pro_teams: Iterable[Row]) -> list[dict]:
    """The 32 defenses, by ESPN's schedule: `Chiefs D/ST`, as ESPN calls them."""
    return [_player(espn_defense_id(team["id"]), f"{team['name']} D/ST", DEFENSE, team=ESPN_TEAMS[team["id"]])
            for team in pro_teams if team.get("id") in ESPN_TEAMS]


# ---------------------------------------------------------------- games

def _eastern(day: date, clock: str) -> datetime:
    hour, minute = clock.split(":")[:2]
    return datetime(day.year, day.month, day.day, int(hour), int(minute), tzinfo=EASTERN).astimezone(timezone.utc)


def games_from_nflverse(games: Iterable[Row], seasons: Iterable[int]) -> list[dict]:
    """The regular season's games of these seasons, with scores and the betting lines (`spread` is by how many the home
    team is favored, `total` the points both are expected to score)."""
    wanted, out = set(seasons), []
    for row in games:
        if not _regular(row) or int(row["season"]) not in wanted or whole(row.get("espn")) is None:
            continue
        home, away = whole(row.get("home_score")), whole(row.get("away_score"))
        out.append({
            "id": whole(row["espn"]), "season": int(row["season"]), "week": int(row["week"]), "kickoff_at": _eastern(date.fromisoformat(row["gameday"]), _text(row.get("gametime")) or NO_TIME_YET),
            "home_team": team_code(row["home_team"]), "away_team": team_code(row["away_team"]),
            "home_score": home, "away_score": away, "status": 1 if home is None or away is None else 3, "period": None, "clock": None,
            "spread": number(row.get("spread_line")), "total": number(row.get("total_line")), "roof": _text(row.get("roof")),
        })
    return out


def games_from_espn(pro_teams: Iterable[Row], season: int, now: datetime) -> list[dict]:
    """The season's games as ESPN's fantasy schedule has them. It carries no score: a game is over when its stats are
    official, and on from its kickoff until then."""
    out: dict[int, dict] = {}
    for team in pro_teams:
        for week, games in (team.get("proGamesByScoringPeriod") or {}).items():
            for game in games:
                home, away = ESPN_TEAMS.get(game.get("homeProTeamId")), ESPN_TEAMS.get(game.get("awayProTeamId"))
                if home is None or away is None or not game.get("date") or not 1 <= int(week) <= WEEKS:
                    continue
                kickoff = datetime.fromtimestamp(game["date"] / 1000, timezone.utc)
                if game.get("startTimeTBD"):
                    kickoff = _eastern(kickoff.astimezone(EASTERN).date(), NO_TIME_YET)
                status = 3 if game.get("statsOfficial") else 2 if kickoff <= now else 1
                out[int(game["id"])] = {"id": int(game["id"]), "season": season, "week": int(week), "kickoff_at": kickoff,
                                        "home_team": home, "away_team": away, "status": status}
    return sorted(out.values(), key=lambda g: (g["week"], g["kickoff_at"], g["id"]))


class Slate:
    """Who a team plays in a week, and in which game."""

    def __init__(self, games: Iterable[Row]) -> None:
        self.of: dict[Key, tuple[Row, str]] = {}
        for game in games:
            self.of[game["home_team"], game["season"], game["week"]] = (game, game["away_team"])
            self.of[game["away_team"], game["season"], game["week"]] = (game, game["home_team"])

    def plays(self, team: Optional[str], season: int, week: int) -> bool:
        return (team, season, week) in self.of

    def kickoffs(self, season: int) -> dict[str, list[tuple[datetime, int]]]:
        """Each team's kickoffs of a season, in order, with their weeks."""
        out: dict[str, list[tuple[datetime, int]]] = defaultdict(list)
        for (team, year, week), (game, _) in self.of.items():
            if year == season:
                out[team].append((game["kickoff_at"], week))
        return {team: sorted(all_of_it) for team, all_of_it in out.items()}


# ---------------------------------------------------------------- what they did

def _sum(row: Row, columns: Iterable[str]) -> float:
    return sum(number(row.get(column)) or 0.0 for column in columns)


def _line(row: Row) -> dict[str, float | int]:
    line = {key: _sum(row, columns) for key, columns in NFLVERSE_STATS.items()}
    line |= {key: _sum(row, [tries]) - _sum(row, [makes]) for key, (tries, makes) in NFLVERSE_MISSES.items()}
    return {key: _trim(value) for key, value in line.items() if value}


def player_weeks(stats: Iterable[Row], snaps: Iterable[Row], rosters: Iterable[Row], players: Iterable[Row], slate: Slate, ids: Ids) -> list[dict]:
    """A row for everybody at a lineup's position who took part in a game: a snap on offense or special teams, or any
    stat. His position is the week's roster's, else the one he is known by."""
    known = {p["id"]: p["position"] for p in players}
    listed: dict[Key, str] = {}
    for row in rosters:
        espn, position = ids.by_gsis.get(row.get("gsis_id") or ""), POSITIONS.get(row.get("position") or "")
        if espn is not None and position and _regular(row):
            listed[espn, *_week(row)] = position
    out: dict[Key, dict] = {}

    def of(espn: int, season: int, week: int, team: Optional[str]) -> Optional[dict]:
        position, at = listed.get((espn, season, week)) or known.get(espn), slate.of.get((team, season, week))
        if position is None or at is None:
            return None
        game, opponent = at
        return out.setdefault((espn, season, week), {
            "player_id": espn, "season": season, "week": week, "team": team, "opponent": opponent, "position": position,
            "game_id": game["id"], "line": {}, "snap_share": None, "final": game["status"] == 3})

    for row in stats:
        espn = ids.by_gsis.get(row.get("player_id") or "")
        if espn is not None and _regular(row, "season_type"):
            mine = of(espn, *_week(row), team_code(row.get("team")))
            if mine is not None:
                mine["line"] = _line(row)
    for row in snaps:
        espn, offense = ids.by_pfr.get(row.get("pfr_player_id") or ""), number(row.get("offense_snaps")) or 0
        if espn is None or not _regular(row) or not (offense or number(row.get("st_snaps"))):
            continue
        mine = of(espn, *_week(row), team_code(row.get("team")))
        if mine is not None:
            mine["snap_share"] = number(row.get("offense_pct"))
    return list(out.values())


def defense_weeks(teams: Iterable[Row], stats: Iterable[Row], slate: Slate) -> list[dict]:
    """A row for each defense and week, counted as ESPN does. Its touchdowns are all but the offense's: on a return, an
    interception, a blocked kick or the other side's fumble (`stats`, the players' lines, tells those from a teammate's).
    The points it allowed leave out what the other defense scored: its touchdowns, less the kick after, and safeties."""
    rows = {(team_code(row["team"]), *_week(row)): row for row in teams if _regular(row, "season_type")}
    teammates: dict[Key, float] = defaultdict(float)
    for row in stats:
        if row.get("position") in _OFFENSE and _regular(row, "season_type"):
            teammates[team_code(row.get("team")), *_week(row)] += _sum(row, ["fumble_recovery_tds"])

    def scored(key: Key) -> float:
        return _sum(rows[key], ["def_tds", "fumble_recovery_tds"]) - teammates.get(key, 0.0)

    out = []
    for (team, season, week), row in rows.items():
        at = slate.of.get((team, season, week))
        if at is None or team is None:
            continue
        game, opponent = at
        line = {key: _sum(row, columns) for key, columns in NFLVERSE_DEFENSE_STATS.items()}
        line["def_td"] = scored((team, season, week)) + _sum(row, ["special_teams_tds"])
        line["pts_allowed"] = float(game["away_score" if game["home_team"] == team else "home_score"] or 0)
        other = rows.get((opponent, season, week))
        if other is not None:
            line["pts_allowed"] -= 6 * scored((opponent, season, week)) + 2 * _sum(other, ["def_safeties"])
            line["yds_allowed"] = _sum(other, ["passing_yards", "rushing_yards"]) - abs(_sum(other, ["sack_yards_lost"]))
        out.append({"player_id": defense_id(team), "season": season, "week": week, "team": team, "opponent": opponent,
                    "position": DEFENSE, "game_id": game["id"], "line": {k: _trim(v) for k, v in line.items() if v},
                    "snap_share": None, "final": game["status"] == 3})
    return out


# ---------------------------------------------------------------- what was known before

def weekly_charts(charts: Iterable[Row], ids: Ids) -> dict[Key, int]:
    """Where a player stood on his team's depth chart, the best of the places it gives him (until 2024)."""
    out: dict[Key, int] = {}
    for row in charts:
        espn, rank = ids.by_gsis.get(row.get("gsis_id") or ""), whole(row.get("depth_team"))
        if espn is None or rank is None or not _regular(row) or row.get("position") not in POSITIONS or row.get("depth_position") in _NOT_OFFENSE:
            continue
        key = (espn, *_week(row))
        out[key] = min(rank, out.get(key, rank))
    return out


def daily_charts(charts: Iterable[Row], season: int, slate: Slate, ids: Ids) -> dict[Key, int]:
    """The same from the charts of every day (since 2025): the last one written before the team's kickoff. The file holds
    a year of days, so a day's chart is let go as soon as a later one speaks for all its weeks."""
    kickoffs = slate.kickoffs(season)
    newest: dict[tuple[str, int], str] = {}
    ranks: dict[tuple[str, int], dict[int, int]] = {}
    speaks_for: dict[tuple[str, str], list[int]] = {}
    for row in charts:
        if row.get("pos_abb") not in _CHART_POSITIONS:
            continue
        team, written, espn, rank = team_code(row.get("team")), row["dt"], ids.by_gsis.get(row.get("gsis_id") or ""), whole(row.get("pos_rank"))
        if team is None or espn is None or rank is None:
            continue
        weeks = speaks_for.get((team, written))
        if weeks is None:
            at = datetime.fromisoformat(written.replace("Z", "+00:00"))
            weeks = [week for kickoff, week in kickoffs.get(team, []) if at <= kickoff and written > newest.get((team, week), "")]
            speaks_for[team, written] = weeks
            for week in weeks:
                newest[team, week], ranks[team, week] = written, {}
        for week in weeks:
            if newest[team, week] == written:
                mine = ranks[team, week]
                mine[espn] = min(rank, mine.get(espn, rank))
    return {(espn, season, week): rank for (_, week), mine in ranks.items() for espn, rank in mine.items()}


def espn_lines(players: Iterable[Row], season: int) -> Lines:
    """ESPN's projected line of each week it was asked for: his team in it, his position and the line. A line that is
    there and empty is ESPN expecting nothing of him."""
    out = {}
    for player in players:
        position = ESPN_POSITIONS.get(player.get("defaultPositionId") or 0)
        if position is None or player.get("id") is None:
            continue
        ids = ESPN_DEFENSE_STATS if position == DEFENSE else ESPN_STATS
        for split in player.get("stats") or []:
            if split.get("statSourceId") != 1 or split.get("statSplitTypeId") != 1 or split.get("seasonId", season) != season:
                continue
            stats = split.get("stats") or {}
            line = {key: _trim(sum(number(stats.get(str(i))) or 0.0 for i in stat_ids)) for key, stat_ids in ids.items()}
            team = ESPN_TEAMS.get(split.get("proTeamId") or 0) or ESPN_TEAMS.get(player.get("proTeamId") or 0)
            out[int(player["id"]), season, int(split["scoringPeriodId"])] = (team, position, {k: v for k, v in line.items() if v})
    return out


def _injury(row: Row) -> dict[str, Optional[str]]:
    status, practice = _text(row.get("report_status")), (row.get("practice_status") or "")[:4]
    return {"report_status": status if status in _REPORTS else None, "practice": _PRACTICES.get(practice),
            "injury": _text(row.get("report_primary_injury")) or _text(row.get("practice_primary_injury"))}


def week_reports(rosters: Iterable[Row], injuries: Iterable[Row], charts: Mapping[Key, int], games: Iterable[Row],
                 lines: Lines, slate: Slate, ids: Ids, weeks: Iterable[Row] = ()) -> list[dict]:
    """What was known of a player before a week's games. One let go has a row only when something else is known of him, and
    a team's week off has none. One on a practice squad has his: ESPN lists him with the team, and nobody could tell him
    from its own players without it. `weeks` is what they did (`player_weeks`): the team he played for
    is the one his row carries, on a week he was moved between two."""
    played_for = {(w["player_id"], w["season"], w["week"]): w["team"] for w in weeks}
    out: dict[Key, dict] = {}

    def row_of(key: Key, team: Optional[str], position: str, roster_status: Optional[str]) -> Optional[dict]:
        team = played_for.get(key, team)
        if not slate.plays(team, key[1], key[2]):
            return None
        return out.setdefault(key, {"player_id": key[0], "season": key[1], "week": key[2], "team": team, "position": position,
                                    "roster_status": roster_status, "depth_rank": None, "report_status": None, "practice": None,
                                    "injury": None, "starter": None, "espn_line": None})

    listed: dict[Key, Row] = {}
    for row in rosters:
        espn = ids.by_gsis.get(row.get("gsis_id") or "")
        if espn is None or not _regular(row) or row.get("position") not in POSITIONS:
            continue
        key, order = (espn, *_week(row)), _ROSTER_ORDER.get(row.get("status") or "", 9)
        if key not in listed or order < _ROSTER_ORDER.get(listed[key].get("status") or "", 9):
            listed[key] = row
    for key, row in listed.items():
        row_of(key, team_code(row.get("team")), POSITIONS[row["position"]], _text(row.get("status")))
    for key, (team, position, line) in lines.items():
        mine = out.get(key) if key in out or not line else row_of(key, team, position, None)
        if mine is not None:
            mine["espn_line"] = line
    for row in injuries:
        espn = ids.by_gsis.get(row.get("gsis_id") or "")
        if espn is not None and _regular(row) and (espn, *_week(row)) in out:
            out[espn, *_week(row)] |= _injury(row)
    for key, rank in charts.items():
        if key in out:
            out[key]["depth_rank"] = rank
    named = {(ids.by_gsis.get(row.get(f"{side}_qb_id") or ""), *_week(row)) for row in games if _regular(row) for side in ("home", "away")}
    has_named = {(team_code(row[f"{side}_team"]), *_week(row)) for row in games if _regular(row) for side in ("home", "away") if _text(row.get(f"{side}_qb_id"))}
    for key, mine in out.items():
        if mine["position"] == "QB" and (mine["team"], key[1], key[2]) in has_named:
            mine["starter"] = key in named
    return [mine for key, mine in out.items()
            if mine["roster_status"] != "CUT" or key in played_for or mine["starter"] or mine["espn_line"]
            or mine["depth_rank"] is not None or mine["report_status"] or mine["practice"]]
