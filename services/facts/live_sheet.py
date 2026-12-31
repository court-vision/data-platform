"""
The night's live sheet, carried on each answer of the live games' read.

gofer's live-stats job hands the sheet in each answer of
POST /v1/internal/live-games/nba to the live wire (gofer's
cmd/live-wire), which streams it to the browsers that have the app open
(server-sent events). The answer is sent when the run's writes are in, so
nothing has to watch the tables for them: the writer's own answer is the push.

The sheet is the night as the run left it, read back from the tables after the
run and its finalize steps: every game's newest score snapshot and every
player's line. The wire works out what changed from one run to the next; nothing
here keeps state. A line has the fields of the backend's GET
/v1/live/players/today (its LivePlayerItem) and a game those of a score
snapshot, so a screen can lay a pushed line over the answer it already holds.

Stamps (`last_updated`, `captured_at`, `written_at`) are UTC without an offset,
as the tables hold them and the backend's live answers print them. A run
rewrites the lines of the games it reads, which moves their `last_updated` even
when nothing else on them changed (a game whose final box score is stored keeps
its stamps), so the wire leaves the stamps out when it compares.

The sheet's shape is schemas/live_stats.py, which gofer's and the browser's types
are generated from: LINE_FIELDS plus `game_date` are its LiveSheetLine. The
frontend puts a pushed line where a line of the backend's LivePlayerItem goes
(leadersFrom in its src/lib/live-wire.ts), both by their generated types, so a
field one side lacks fails its typecheck.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime
from typing import Any

from db.base import db

# Every line of the date, best first, with the player's name and ESPN id (one
# query; the date index on nba.live_player_stats).
SHEET_LINES_SQL = """
    SELECT l.player_id, p.espn_id, p.name, l.game_id, l.game_status, l.period,
           l.game_clock, l.fpts, l.pts, l.reb, l.ast, l.stl, l.blk, l.tov, l.min,
           l.fgm, l.fga, l.fg3m, l.fg3a, l.ftm, l.fta, l.on_court, l.last_updated
    FROM nba.live_player_stats l
    JOIN nba.players p ON p.id = l.player_id
    WHERE l.game_date = %(game_date)s
    ORDER BY l.fpts DESC, l.player_id
"""

# The newest snapshot of each game, one index read per game (game_id,
# captured_at), as LATEST_SNAPSHOTS_SQL in cv_core/db/models/nba/live_game_score_snapshots.py.
SHEET_GAMES_SQL = """
    SELECT g.game_id, s.home_team, s.away_team, s.home_score, s.away_score,
           s.period, s.game_clock, s.game_status, s.captured_at
    FROM unnest(%(game_ids)s::varchar[]) AS g(game_id)
    CROSS JOIN LATERAL (
        SELECT home_team, away_team, home_score, away_score, period,
               game_clock, game_status, captured_at
        FROM nba.live_game_score_snapshots
        WHERE game_id = g.game_id AND game_date = %(game_date)s
        ORDER BY captured_at DESC
        LIMIT 1
    ) s
    ORDER BY g.game_id
"""

LINE_FIELDS = (
    "player_id", "espn_id", "player_name", "game_id", "game_status", "period",
    "game_clock", "fpts", "pts", "reb", "ast", "stl", "blk", "tov", "min",
    "fgm", "fga", "fg3m", "fg3a", "ftm", "fta", "on_court", "last_updated",
)

GAME_FIELDS = (
    "game_id", "home_team", "away_team", "home_score", "away_score",
    "period", "game_clock", "game_status", "captured_at",
)


def _stamp(at: datetime | None) -> str | None:
    return at.isoformat() if at is not None else None


def sheet_from_rows(game_date: date, line_rows: Iterable[tuple], game_rows: Iterable[tuple]) -> dict[str, Any]:
    """The sheet from the two queries' rows (in LINE_FIELDS and GAME_FIELDS order)."""
    lines = []
    for row in line_rows:
        line = dict(zip(LINE_FIELDS, row))
        line["game_date"] = game_date.isoformat()
        line["last_updated"] = _stamp(line["last_updated"])
        lines.append(line)
    games = []
    for row in game_rows:
        game = dict(zip(GAME_FIELDS, row))
        game["captured_at"] = _stamp(game["captured_at"])
        games.append(game)
    stamps = [line["last_updated"] for line in lines] + [game["captured_at"] for game in games]
    return {
        "game_date": game_date.isoformat(),
        # ISO strings of one format sort as the times they name.
        "written_at": max((s for s in stamps if s), default=None),
        "games": games,
        "lines": lines,
    }


def live_sheet(game_date: date, slate: Iterable[str] = ()) -> dict[str, Any]:
    """The date's sheet: the newest snapshot of each game of `slate` or with a
    line, and every line. Blocking DB (call it through run_in_db_thread)."""
    line_rows = db.execute_sql(SHEET_LINES_SQL, {"game_date": game_date}).fetchall()
    game_ids = sorted(set(slate) | {row[LINE_FIELDS.index("game_id")] for row in line_rows})
    game_rows = (
        db.execute_sql(SHEET_GAMES_SQL, {"game_ids": game_ids, "game_date": game_date}).fetchall()
        if game_ids
        else []
    )
    return sheet_from_rows(game_date, line_rows, game_rows)
