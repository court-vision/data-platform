"""
Football's facts into the tables of schema `nfl`: which source has the say on what.

Two pipelines write them, each at its own hour, and neither may undo what the other knows better:

                  ESPN (`nfl_week`, every hour)                nflverse (`nfl_stats`, every night)
    players       name, position, team, how he is today        ids at the other sites, birth, draft, picture
    games         the schedule, and that a game has begun      scores, betting lines, roof, that it is final
    player_weeks                                               all of it
    week_reports  its projection                               all the rest
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from peewee import EXCLUDED, SQL, Case

from cv_core.db.models.nfl import Game, Player, PlayerWeek, WeekReport
from cv_core.db.models.nfl.games import FINAL
from db.base import db
from services.facts.transformers import nfl
from services.facts.upserts import fill, take, upsert, upsert_listed

SAID = ("roster_status", "depth_rank", "report_status", "practice", "injury", "starter")
"""What nflverse's reports say of a player's week, beside his team and position."""

PLAYED = SQL("EXISTS (SELECT 1 FROM nfl.player_weeks w WHERE (w.player_id, w.season, w.week) = (EXCLUDED.player_id, EXCLUDED.season, EXCLUDED.week))")
"""Whether nflverse has a line of the player's for the week of the report being written."""


# ---------------------------------------------------------------- ESPN's word

def store_listed(players: Sequence[Mapping[str, Any]]) -> int:
    return upsert_listed(Player, players, "name", "name_normalized", "position", "team", "injury_status")


def store_schedule(games: Sequence[Mapping[str, Any]]) -> int:
    """The schedule. A game that is final stays it; one put off after its hour had come is to come again."""
    status = Case(None, ((Game.status == FINAL, FINAL),), EXCLUDED.status)
    return upsert(Game, games, {**take("season", "week", "kickoff_at", "home_team", "away_team"), "status": status})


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
    return upsert(WeekReport, rows, {**whose, **take("espn_line")}) + _expect_nothing(nothing)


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
    return upsert(Player, players, fill(Player, "gsis_id", "yahoo_id", "birth_date", "rookie_season", "draft_pick", "headshot_url"))


def store_results(games: Sequence[Mapping[str, Any]]) -> int:
    status = Case(None, ((EXCLUDED.status == FINAL, FINAL),), Game.status)
    return upsert(Game, games, {**fill(Game, "home_score", "away_score", "spread", "total", "roof"), "status": status})


def store_player_weeks(rows: Sequence[Mapping[str, Any]]) -> int:
    """What they did. A game's rows are all of it: a player whose only stat the league took back has none any more."""
    written = upsert(PlayerWeek, rows, take("team", "opponent", "position", "game_id", "line", "snap_share", "final"))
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
        whose = take("team", "position") | fill(WeekReport, "espn_line")
    else:
        theirs = EXCLUDED.roster_status.is_null(False) | PLAYED
        whose = {name: Case(None, ((theirs, getattr(EXCLUDED, name)),), WeekReport._meta.fields[name]) for name in ("team", "position")}
    return upsert(WeekReport, rows, whose | take(*SAID)) + _unsay(rows)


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
