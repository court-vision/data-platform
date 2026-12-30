"""
Football's facts into the tables of schema `nfl`: which source has the say on what.

Two pipelines write them, each at its own hour, and neither may undo what the other knows better:

                  ESPN (`nfl_week`, every hour)                nflverse (`nfl_stats`, every night)
    players       name, position, team, how he is today        ids at the other sites, birth, draft, picture
    games         the schedule, and that a game has begun      scores, betting lines, roof, that it is final
    player_weeks                                               all of it
    week_reports  its projection                               all the rest

A row that would say nothing new is left alone, so `updated_at` is when a row last changed.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, Type

from peewee import EXCLUDED, SQL, Case, Expression, Model, Tuple, fn

from cv_core.db.models.nfl import Game, Player, PlayerWeek, WeekReport
from cv_core.db.models.nfl.games import FINAL
from db.base import db
from pipelines.transformers import nfl

BATCH = 1000

SAID = ("roster_status", "depth_rank", "report_status", "practice", "injury", "starter")
"""What nflverse's reports say of a player's week, beside his team and position."""

PLAYED = SQL("EXISTS (SELECT 1 FROM nfl.player_weeks w WHERE (w.player_id, w.season, w.week) = (EXCLUDED.player_id, EXCLUDED.season, EXCLUDED.week))")
"""Whether nflverse has a line of the player's for the week of the report being written."""


def _upsert(table: Type[Model], rows: Sequence[Mapping[str, Any]], on_conflict: Mapping[str, Any]) -> int:
    """Insert the rows, and where one is there, set these columns of it if any of them changes. How many were written.

    In the order of their key: a row that is left alone is locked all the same, so two runs that came to the same rows in
    two orders would wait for each other for ever."""
    if not rows:
        return 0
    field, key = table._meta.fields, [k.name for k in table._meta.get_primary_keys()]
    rows = sorted(rows, key=lambda row: [row[name] for name in key])
    changed = Expression(
        Tuple(*(field[name] for name in on_conflict)), "IS DISTINCT FROM", Tuple(*on_conflict.values()), flat=True)
    update = {field[name]: value for name, value in on_conflict.items()} | {field["updated_at"]: EXCLUDED.updated_at}
    now, written = datetime.now(timezone.utc), 0
    with db.atomic():
        for start in range(0, len(rows), BATCH):
            query = (table.insert_many([{**row, "updated_at": now} for row in rows[start:start + BATCH]])
                     .on_conflict(conflict_target=list(table._meta.get_primary_keys()), update=update, where=changed))
            written += db.execute(query).rowcount
    return written


def _take(*columns: str) -> dict[str, Any]:
    """The new row's word."""
    return {name: getattr(EXCLUDED, name) for name in columns}


def _fill(table: Type[Model], *columns: str) -> dict[str, Any]:
    """The new row's word where it has one, else what stands."""
    return {name: fn.COALESCE(getattr(EXCLUDED, name), table._meta.fields[name]) for name in columns}


# ---------------------------------------------------------------- ESPN's word

def store_listed(players: Sequence[Mapping[str, Any]]) -> int:
    """Everybody ESPN lists today. A player it has let go of is on no team any more."""
    written = _upsert(Player, players, _take("name", "name_normalized", "position", "team", "injury_status"))
    gone = (Player.update({Player.team: None, Player.injury_status: None, Player.updated_at: datetime.now(timezone.utc)})
            .where(Player.id.not_in([p["id"] for p in players]), Player.team.is_null(False) | Player.injury_status.is_null(False)))
    return written + gone.execute()


def store_schedule(games: Sequence[Mapping[str, Any]]) -> int:
    """The schedule. A game that is final stays it; one put off after its hour had come is to come again."""
    status = Case(None, ((Game.status == FINAL, FINAL),), EXCLUDED.status)
    return _upsert(Game, games, {**_take("season", "week", "kickoff_at", "home_team", "away_team"), "status": status})


def store_lines(lines: nfl.Lines, slate: nfl.Slate) -> int:
    """ESPN's projections. nflverse says which team a player's week was for once it has him on a roster or in a game.
    Somebody ESPN expects nothing of has no row for that alone, but one that is there is told so: he may have been
    projected an hour ago."""
    rows, nothing = [], []
    for (player_id, season, week), (team, position, line) in lines.items():
        if line and slate.plays(team, season, week):
            rows.append({"player_id": player_id, "season": season, "week": week, "team": team, "position": position, "espn_line": line})
        elif not line:
            nothing.append((player_id, season, week))
    theirs = WeekReport.roster_status.is_null(False) | PLAYED
    whose = {name: Case(None, ((theirs, WeekReport._meta.fields[name]),), getattr(EXCLUDED, name)) for name in ("team", "position")}
    return _upsert(WeekReport, rows, {**whose, **_take("espn_line")}) + _expect_nothing(nothing)


def _expect_nothing(keys: Sequence[nfl.Key]) -> int:
    if not keys:
        return 0
    player_ids, seasons, weeks = (list(part) for part in zip(*keys))
    return db.execute_sql("""
        UPDATE nfl.week_reports r SET espn_line = '{}', updated_at = now()
        FROM unnest(%s::bigint[], %s::smallint[], %s::smallint[]) AS k (player_id, season, week)
        WHERE (r.player_id, r.season, r.week) = (k.player_id, k.season, k.week) AND r.espn_line IS DISTINCT FROM '{}'
    """, (player_ids, seasons, weeks)).rowcount


# ---------------------------------------------------------------- nflverse's word

def store_known(players: Sequence[Mapping[str, Any]]) -> int:
    """Who a player is. His name and position here are only for one ESPN doesn't list."""
    return _upsert(Player, players, _fill(Player, "gsis_id", "yahoo_id", "birth_date", "rookie_season", "draft_pick", "headshot_url"))


def store_results(games: Sequence[Mapping[str, Any]]) -> int:
    status = Case(None, ((EXCLUDED.status == FINAL, FINAL),), Game.status)
    return _upsert(Game, games, {**_fill(Game, "home_score", "away_score", "spread", "total", "roof"), "status": status})


def store_player_weeks(rows: Sequence[Mapping[str, Any]]) -> int:
    """What they did. A game's rows are all of it: a player whose only stat the league took back has none any more."""
    written = _upsert(PlayerWeek, rows, _take("team", "opponent", "position", "game_id", "line", "snap_share", "final"))
    if not rows:
        return written
    taken_back = db.execute_sql("""
        DELETE FROM nfl.player_weeks w WHERE w.game_id = ANY(%s::bigint[]) AND NOT EXISTS (
            SELECT 1 FROM unnest(%s::bigint[], %s::bigint[]) AS k (player_id, game_id)
            WHERE (k.player_id, k.game_id) = (w.player_id, w.game_id))
    """, (list({r["game_id"] for r in rows}), [r["player_id"] for r in rows], [r["game_id"] for r in rows]))
    return written + taken_back.rowcount


def store_reports(rows: Sequence[Mapping[str, Any]], with_lines: bool) -> int:
    """What was known before the games, a season's or more at a time. `with_lines`: they carry ESPN's projections as just
    read from it. Else those are our own of a while ago, which an hour's run may have replaced since, and so is the team of
    a player whom nothing but his projection puts on one."""
    if with_lines:
        whose = _take("team", "position") | _fill(WeekReport, "espn_line")
    else:
        theirs = EXCLUDED.roster_status.is_null(False) | PLAYED
        whose = {name: Case(None, ((theirs, getattr(EXCLUDED, name)),), WeekReport._meta.fields[name]) for name in ("team", "position")}
    return _upsert(WeekReport, rows, whose | _take(*SAID)) + _unsay(rows)


def _unsay(rows: Sequence[Mapping[str, Any]]) -> int:
    """A player these seasons' reports have nothing on for a week any more has nothing said of him there. ESPN's
    projection of him, if he has one, stays."""
    if not rows:
        return 0
    return db.execute_sql(f"""
        UPDATE nfl.week_reports r SET {", ".join(f"{name} = NULL" for name in SAID)}, updated_at = now()
        WHERE r.season = ANY(%s::smallint[]) AND num_nonnulls({", ".join(f"r.{name}" for name in SAID)}) > 0 AND NOT EXISTS (
            SELECT 1 FROM unnest(%s::bigint[], %s::smallint[], %s::smallint[]) AS k (player_id, season, week)
            WHERE (k.player_id, k.season, k.week) = (r.player_id, r.season, r.week))
    """, (list({r["season"] for r in rows}), [r["player_id"] for r in rows], [r["season"] for r in rows], [r["week"] for r in rows])).rowcount


def stored_lines(season: int) -> nfl.Lines:
    """ESPN's projections of a season as `nfl_week` left them."""
    r = WeekReport
    rows: Iterable[tuple] = r.select(r.player_id, r.week, r.team, r.position, r.espn_line).where(
        r.season == season, r.espn_line.is_null(False)).tuples()
    return {(player_id, season, week): (team, position, line) for player_id, week, team, position, line in rows}
