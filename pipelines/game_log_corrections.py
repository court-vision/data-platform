"""
The season's stored box scores, compared with the NBA's game log as it is now.

player_game_stats reads a night once, an hour or two after its last game. The
NBA goes on editing after that: a steal re-credited the next afternoon, a shot
moved from one player to another, a turnover added. Season totals
(player_season_stats) are read again every night and follow those edits; the
stored lines never did. By 2026-12-03 fourteen players' season totals had moved
away from their game rows (Devin Booker, 2026-11-20 against Utah: stored with
3 turnovers and 22 shots, the log now has 4 and 21), and a line a night's run
did not store was never looked for again.

So each night, once its own lines are written, player_game_stats reads the
season's log up to the night before in one call and hands it here. A stored
line whose numbers differ from the log's is to be rewritten, a line the log has
and the table does not is to be written. The night itself is left to the
per-date read that has just stored it. Nothing is deleted: a stored line the
log no longer has is reported and kept.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any, Iterable, Mapping, Optional

from db.models.nba.games import FANTASY_SEASON_TYPES, season_type_for
from db.models.nba.player_game_stats import PlayerGameStats
from pipelines.game_logs import (
    EXTRA_COLUMNS,
    STAT_COLUMNS,
    box_score_stats,
    parse_game_date,
    player_identity,
    team_id,
)

# What a correction is: a change to the NBA's own numbers on a line. `fpts` is
# ours, and is recomputed with the line whenever one is rewritten.
COMPARED = (*STAT_COLUMNS, "min")

# The columns of a PlayerGameLogs row a line is built from (it sends about 70).
LOG_COLUMNS = (
    "GAME_ID", "GAME_DATE", "PLAYER_ID", "PLAYER_NAME", "TEAM_ABBREVIATION", "MIN",
    *STAT_COLUMNS.values(), *EXTRA_COLUMNS.values(),
)


@dataclass(frozen=True)
class Correction:
    """A log row to store: a line the table lacks (`changed` empty) or has differently."""

    row: Mapping[str, Any]
    player_id: int
    game_id: str
    game_date: date
    # column -> (stored, logged)
    changed: dict[str, tuple] = field(default_factory=dict)

    @property
    def missing(self) -> bool:
        return not self.changed


def log_rows(frame) -> list[dict]:
    """A PlayerGameLogs frame as plain rows, cut to the columns a line needs."""
    if frame is None or frame.empty:
        return []
    return frame[[column for column in LOG_COLUMNS if column in frame.columns]].to_dict("records")


def changes(line: Mapping[str, Any], team: Optional[str], stored: Mapping[str, Any]) -> dict[str, tuple]:
    """Where the log's line differs from the stored one: column -> (stored, logged)."""
    changed = {col: (stored[col], line[col]) for col in COMPARED if stored[col] != line[col]}
    for col in EXTRA_COLUMNS:
        # Only a value against a value. NULL is a row from before the column
        # existed, or a payload without it: neither is the NBA changing its mind.
        if line.get(col) is not None and stored.get(col) is not None and stored[col] != line[col]:
            changed[col] = (stored[col], line[col])
    if team is not None and stored["team"] != team:
        changed["team"] = (stored["team"], team)
    return changed


def _fantasy_lines(rows: Iterable[Mapping[str, Any]], through: date):
    """(row, player_id, game_id, game_date) of each row that is a fantasy game's line up to `through`.

    The regular season and the Cup final: whatever else the log sends for
    those nights (it sends every season type when asked for none) is not this
    table's nightly business. A (player, game) the log repeats counts once.
    """
    seen: set[tuple[int, str]] = set()
    for row in rows:
        game_id = str(row.get("GAME_ID") or "").strip()
        if season_type_for(game_id) not in FANTASY_SEASON_TYPES:
            continue
        identity = player_identity(row)
        game_date = parse_game_date(row.get("GAME_DATE"))
        if identity is None or game_date is None or game_date > through:
            continue
        if (identity[0], game_id) in seen:
            continue
        seen.add((identity[0], game_id))
        yield row, identity[0], game_id, game_date


def first_night(rows: Iterable[Mapping[str, Any]], through: date) -> Optional[date]:
    """The earliest night the log has a fantasy line for, or None when it has none up to `through`."""
    return min((game_date for _, _, _, game_date in _fantasy_lines(rows, through)), default=None)


def corrections(
    rows: Iterable[Mapping[str, Any]],
    stored: Iterable[Mapping[str, Any]],
    through: date,
) -> tuple[list[Correction], list[Mapping[str, Any]]]:
    """(lines to store, stored lines the log does not have) for the nights up to `through`.

    `rows` are PlayerGameLogs rows and `stored` the table's lines for the same
    nights (`stored_lines` from `first_night`). A row finds its stored line the
    way the upsert does: by game, then by date for a line stored before its
    game was known.
    """
    stored = list(stored)
    by_game = {(line["player"], line["game"]): line for line in stored if line["game"]}
    by_date = {(line["player"], line["game_date"]): line for line in stored}

    found: list[Correction] = []
    matched: set[int] = set()
    for row, player_id, game_id, game_date in _fantasy_lines(rows, through):
        held = by_game.get((player_id, game_id)) or by_date.get((player_id, game_date))
        if held is None:
            found.append(Correction(row, player_id, game_id, game_date))
            continue
        matched.add(held["id"])
        changed = changes(box_score_stats(row), team_id(row.get("TEAM_ABBREVIATION")), held)
        if held["game_date"] != game_date:
            # Found by its game under another night: the upsert finds it the
            # same way and moves it, rather than storing the game twice.
            changed["game_date"] = (held["game_date"], game_date)
        if changed:
            found.append(Correction(row, player_id, game_id, game_date, changed))

    return found, [line for line in stored if line["id"] not in matched]


def stored_lines(since: date, through: date) -> list[dict]:
    """The fantasy lines stored for the nights `since`..`through`, as plain rows. Blocking DB.

    Keys are the model's field names: `player`, `game` and `team` hold the ids.
    """
    columns = [
        PlayerGameStats.id, PlayerGameStats.player, PlayerGameStats.game,
        PlayerGameStats.game_date, PlayerGameStats.team,
        *(getattr(PlayerGameStats, col) for col in (*COMPARED, *EXTRA_COLUMNS)),
    ]
    return list(
        PlayerGameStats.select(*columns)
        .where(PlayerGameStats.game_date.between(since, through) & PlayerGameStats.for_fantasy())
        .dicts()
    )
