"""
The season's stored box scores, compared with the NBA's game log as it is now.

player_game_stats reads a night once, an hour or two after its last game. The
NBA goes on editing after that: a steal re-credited the next afternoon, a shot
moved from one player to another, a turnover added. Season totals
(player_season_stats) are read again every night and follow those edits (at a
player's next game, and since 2026-12-06 between his games too); the stored
lines never did. By 2026-12-03 fourteen players' season totals had moved
away from their game rows (Devin Booker, 2026-11-20 against Utah: stored with
3 turnovers and 22 shots, the log now has 4 and 21), and a line a night's run
did not store was never looked for again.

So each night, once its own lines are written, player_game_stats reads the
season's log up to the night before and hands it here. A stored line whose
numbers differ from the log's is to be rewritten, a line the log has and the
table does not is to be written. The night itself is left to the per-date read
that has just stored it. Nothing is deleted: a stored line the log no longer
has is reported and kept.

The log is read a few nights at a time, newest first (`read_log_back`), not as
one answer. The whole season in one request was the first design, and on its
first night in production (2026-12-05, about 7,000 lines by then) the request
broke off through the proxy after twenty seconds (curl 56, a failed TLS read),
where a night's own read of a few hundred lines takes a second or two. A
request for a week is not far from the ones that work every night; one that
fails anyway is asked for again as fewer nights, down to the single night the
nightly read asks for.
What was read is compared even when the pass stops short of the season's first
night, so a bad night for the NBA's API costs the oldest nights their turn,
which they get on the next night's run.

One kind of difference is not the NBA changing its mind. A line can hold a
number from the game's box score, where the log and the season totals disagreed
and the box score sided with the totals (pipelines/box_score_settlement.py);
the line then notes the log's number for that stat in `game_log_says`. While
the log goes on saying the noted number, that stat is left as it stands
(`kept_from_box_score`), whatever else on the line is rewritten. The night the
log says another number, the line takes the log's again and the note goes.

A line's game can be missing as well as its numbers. A line is stored without a
game when nba.games does not hold the game yet (the column is a foreign key),
and the per-date read links it once the game is there. The Cup final gets no
per-date read: it is played on a night with no other game, three days after
its teams are known, and the schedule was read weekly then, so on 2026-12-11 nothing
ran for it and its 22 lines arrived here on the next game night with no game to
hang on. They then read as regular-season games to everything that tells the two
apart by the game id: the check of the games' ids, and the box score
settlement, which closes the book of a player whose lines and season totals
count different games. So the pass makes the Cup final's game from its own
lines when the schedule has not brought it (`cup_finals_to_add`), and a stored
line with no game is written again once its game is known (`corrections`).
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, Callable, Collection, Iterable, Mapping, Optional

from peewee import fn

from cv_core.db.models.nba.games import FANTASY_SEASON_TYPES, Game, season_type_for
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from services.facts.game_logs import (
    EXTRA_COLUMNS,
    STAT_COLUMNS,
    box_score_stats,
    games_from_logs,
    parse_game_date,
    player_identity,
    team_id,
)

CUP_FINAL = "cup_final"

# What a correction is: a change to the NBA's own numbers on a line. `fpts` is
# ours, and is recomputed with the line whenever one is rewritten.
COMPARED = (*STAT_COLUMNS, "min")

# The columns of a PlayerGameLogs row a line is built from (it sends about 70).
# MATCHUP is not on a line: it is how a game made from its lines knows its home team.
LOG_COLUMNS = (
    "GAME_ID", "GAME_DATE", "PLAYER_ID", "PLAYER_NAME", "TEAM_ABBREVIATION", "MATCHUP", "MIN",
    *STAT_COLUMNS.values(), *EXTRA_COLUMNS.values(),
)

# Nights one request asks for to begin with. A week is about 1,100 lines (some
# fifty games); a request that fails halves the nights asked for from then on.
SPAN_NIGHTS = 7
# Seconds one request may take (a night's own read answers in a second or two).
READ_TIMEOUT = 30
# Seconds the pass may spend before it asks for nothing more. It runs inside
# the post-game batch, ahead of nine other pipelines: a season of healthy
# answers fits several times over, and a night of slow ones gives up here.
READ_BUDGET = 240.0
# Seconds between requests, as the extractor's other loops over stats.nba.com.
PAUSE_BETWEEN_READS = 0.6


@dataclass(frozen=True)
class Correction:
    """A log row to store: a line the table lacks (`changed` empty) or has differently."""

    row: Mapping[str, Any]
    player_id: int
    game_id: str
    game_date: date
    # column -> (stored, logged)
    changed: dict[str, tuple] = field(default_factory=dict)
    # stat -> the stored number that stays, for a stat the line holds at the box score's
    kept: dict[str, int] = field(default_factory=dict)

    @property
    def missing(self) -> bool:
        return not self.changed


def log_rows(frame) -> list[dict]:
    """A PlayerGameLogs frame as plain rows, cut to the columns a line needs."""
    if frame is None or frame.empty:
        return []
    return frame[[column for column in LOG_COLUMNS if column in frame.columns]].to_dict("records")


def kept_from_box_score(line: Mapping[str, Any], stored: Mapping[str, Any]) -> dict[str, int]:
    """The stats a stored line keeps as the box score has them: stat -> the stored number.

    A stat is kept while the log still says the number the line noted for it
    when it took the box score's (`game_log_says`). A log that has moved since
    is the NBA correcting the log, and the line follows it like any other.
    """
    note = stored.get("game_log_says") or {}
    return {stat: stored[stat] for stat, logged in note.items() if stat in STAT_COLUMNS and line[stat] == logged}


def changes(line: Mapping[str, Any], team: Optional[str], stored: Mapping[str, Any]) -> dict[str, tuple]:
    """Where the log's line differs from the stored one: column -> (stored, logged).

    Not a stat the line keeps from the box score. A note the log has outgrown
    is a difference of its own, `game_log_says`: (the note, what is left of
    it), so the line is written again without it even when the log has only
    come round to the number the line already held.
    """
    kept = kept_from_box_score(line, stored)
    changed = {col: (stored[col], line[col]) for col in COMPARED if col not in kept and stored[col] != line[col]}
    note = stored.get("game_log_says") or {}
    if set(note) - set(kept):
        changed["game_log_says"] = (note, {stat: note[stat] for stat in kept} or None)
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


def cup_finals_to_add(
    rows: Iterable[Mapping[str, Any]],
    through: date,
    known_games: Collection[str],
) -> tuple[list[dict], list[str]]:
    """(nba.games rows, unreadable game ids) for the Cup finals up to `through` that `known_games` lacks.

    Only the Cup final. Every regular-season game is on the schedule months
    ahead and is marked final by game_schedule under rules of its own (a log
    row can be a fourth-quarter moment); the final is the one fantasy game the
    schedule can miss altogether. The nights read here ended at least a day
    ago, and the game is built as the history load builds every game
    (`games_from_logs`): its teams from the lines, each score the sum of its
    players' points.
    """
    lines = [
        row for row, _, game_id, _ in _fantasy_lines(rows, through)
        if season_type_for(game_id) == CUP_FINAL and game_id not in known_games
    ]
    games, unreadable = games_from_logs(lines)
    # A final has a winner and both teams scored: anything else is a log that
    # has one team's lines or none of the points yet, and waits a night.
    decided = [
        game for game in games
        if game["home_score"] > 0 and game["away_score"] > 0 and game["home_score"] != game["away_score"]
    ]
    return decided, sorted({*unreadable, *(game["game_id"] for game in games if game not in decided)})


def known_games(season: str) -> set[str]:
    """The ids of the season's fantasy games in nba.games. Blocking DB."""
    query = Game.select(Game.game_id).where((Game.season == season) & Game.season_type.in_(FANTASY_SEASON_TYPES))
    return {game_id for (game_id,) in query.tuples()}


def first_game_night(season: str, through: date) -> Optional[date]:
    """The season's first night with a fantasy game in nba.games, or None when it has none up to `through`. Blocking DB."""
    return (
        Game.select(fn.MIN(Game.game_date))
        .where(
            (Game.season == season)
            & Game.season_type.in_(FANTASY_SEASON_TYPES)
            & (Game.game_date <= through)
        )
        .scalar()
    )


@dataclass(frozen=True)
class LogRead:
    """What a pass back through the season's log brought: the rows of the nights `reached`..`through`."""

    rows: list[dict]
    # The earliest night read; None when not even the newest nights were.
    reached: Optional[date]
    # Why the pass stopped before the season's first night; None when it got there.
    cut_short: Optional[str] = None
    requests: int = 0


def read_log_back(read: Callable[[date, date], Any], since: date, through: date, log) -> LogRead:
    """Read the log for the nights `through` back to `since`, a span of nights at a time. Blocking.

    `read(start, end)` is one request for the nights `start`..`end` and returns
    a PlayerGameLogs frame. A span of several nights that fails is asked for
    again as half as many, and so is every span after it: what broke one week
    is not tried on the next. A single night is asked for twice; when that
    fails too the API is not answering, and the pass ends with what it has.
    The nights read are always the newest ones without a gap, which is what
    lets them be compared without the rest.
    """
    rows: list[dict] = []
    reached: Optional[date] = None
    requests = 0
    nights = SPAN_NIGHTS
    asked_twice = False
    started = time.monotonic()
    end = through

    while end >= since:
        if time.monotonic() - started > READ_BUDGET:
            return LogRead(rows, reached, f"out of time after {READ_BUDGET:.0f} s", requests)
        start = max(since, end - timedelta(days=nights - 1))
        if requests:
            time.sleep(PAUSE_BETWEEN_READS)  # noqa: TID251 paces the NBA
        requests += 1
        try:
            frame = read(start, end)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            log.warning("season_game_log_span_failed", start=str(start), end=str(end), error=error)
            if start < end:
                nights = max(1, ((end - start).days + 1) // 2)
            elif asked_twice:
                return LogRead(rows, reached, error, requests)
            else:
                asked_twice = True
            continue
        asked_twice = False
        rows.extend(log_rows(frame))
        reached = start
        end = start - timedelta(days=1)

    return LogRead(rows, reached, None, requests)


def corrections(
    rows: Iterable[Mapping[str, Any]],
    stored: Iterable[Mapping[str, Any]],
    through: date,
    known_games: Collection[str] = frozenset(),
) -> tuple[list[Correction], list[Mapping[str, Any]]]:
    """(lines to store, stored lines the log does not have) for the nights up to `through`.

    `rows` are PlayerGameLogs rows and `stored` the table's lines for the same
    nights (`stored_lines` from the earliest night the rows were read for). A
    row finds its stored line the way the upsert does: by game, then by date
    for a line stored before its game was known.

    `known_games` are the game ids nba.games holds. A stored line with no game
    whose game is among them is a difference of its own, `game`: its numbers
    may be the log's to the unit, and it is written again so the upsert links
    it. Until the game is known there is nothing to link it to, and it waits.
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
        line = box_score_stats(row)
        changed = changes(line, team_id(row.get("TEAM_ABBREVIATION")), held)
        if held["game_date"] != game_date:
            # Found by its game under another night: the upsert finds it the
            # same way and moves it, rather than storing the game twice.
            changed["game_date"] = (held["game_date"], game_date)
        if not held["game"] and game_id in known_games:
            changed["game"] = (None, game_id)
        if changed:
            found.append(Correction(row, player_id, game_id, game_date, changed, kept_from_box_score(line, held)))

    return found, [line for line in stored if line["id"] not in matched]


def stored_lines(since: date, through: date) -> list[dict]:
    """The fantasy lines stored for the nights `since`..`through`, as plain rows. Blocking DB.

    Keys are the model's field names: `player`, `game` and `team` hold the ids.
    """
    columns = [
        PlayerGameStats.id, PlayerGameStats.player, PlayerGameStats.game,
        PlayerGameStats.game_date, PlayerGameStats.team, PlayerGameStats.game_log_says,
        *(getattr(PlayerGameStats, col) for col in (*COMPARED, *EXTRA_COLUMNS)),
    ]
    return list(
        PlayerGameStats.select(*columns)
        .where(PlayerGameStats.game_date.between(since, through) & PlayerGameStats.for_fantasy())
        .dicts()
    )
