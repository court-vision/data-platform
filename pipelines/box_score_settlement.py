"""
Game lines settled from the box score, where the NBA's game log and its season
totals disagree and go on disagreeing.

The lines in nba.player_game_stats are the NBA's game log (PlayerGameLogs), and
the rows in nba.player_season_stats its leaders feed. Each table is held to its
own source every night (pipelines/game_log_corrections.py for the lines,
player_season_stats' `_follow_corrections` for the totals), and that brings the
two together whenever the NBA's two feeds agree. They do not always agree. On
2026-11-29 the game log gave Ty Jerome 2 turnovers against the Lakers and has
said so ever since, while the leaders feed has counted 3 from that night on.
Walter Clayton Jr. in Dallas on 2026-12-02: 1 in the log, 2 in the totals. Both
tables were right about their source, the Quality page named the player for a
week (until the check's baseline passed the game), and his line stayed a
turnover short of what ESPN's box score and Basketball Reference show, which is
the totals' number.

So where the two feeds leave a gap, the game's box score is asked, and the line
takes the box score's number when that is the number the season totals counted
(James's pick, 2026-12-08). The rules, in the order the pass applies them:

Whose lines are looked at. A player with a season row dated in the last
`WINDOW_NIGHTS` nights whose newest row counts as many games as he has
regular-season lines. His gap is that row minus the sum of his lines, a stat at
a time.

Where a gap opened. A season row is written when the games played move, so two
consecutive rows bracket the game the total moved for (two games, when a night
was read late). The step of the total between the rows, minus the lines of
those nights, is what that game's line is off by. A step is worth a box score
when it points the way the gap does and is no larger than it: then closing it
can only bring the lines nearer the total.

When. Not until the lines have been at rest for `AT_REST`, which is two
nightly runs. Most disagreements are one feed a day ahead of the other with a
correction, and the two nightly comparisons close those on their own.

Which box score. The NBA's own first (the live box score, once final), then
ESPN's. A box score settles a step when its numbers for the bracketed games
differ from the lines by exactly the step: the box score and the season total
say the same thing about the game, against the log. Then the line takes the
box score's number for that stat, its fantasy points are recomputed, and
`game_log_says` on the line notes the log's number. The nightly comparison with
the log reads that note (`game_log_corrections.kept_from_box_score`): the stat
is left alone while the log goes on saying that number, and is the log's again
the night the log says another.

Back to the log. A line holding a box score's number gives it up when the
season total comes round to the log: when putting the log's number back brings
his lines nearer his total. That is what undoes a settlement made while one
feed was only slow.

What no box score settles is logged with what each of them said, and asked
again the next night while the game is inside the window. Nothing here fails
the season run it is part of.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Callable, Iterator, Mapping, Optional, Sequence

from cv_core.season import start_year
from db.base import db
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.player_season_stats import PlayerSeasonStats
from cv_core.db.models.nba.players import Player
from services.facts.game_logs import STAT_COLUMNS
from pipelines.live_game_stats import box_score_lines
from services.facts.readiness import REGULAR_SEASON_PREFIX
from services.facts.transformers import calculate_fantasy_points

# The numbers a season row and a game line both hold.
STATS = tuple(STAT_COLUMNS)

# Nights back from the batch's night a gap may have opened and still be settled.
# Twice the Quality check's week: the check goes quiet about a gap once its
# baseline passes the game, and the line is no less wrong for that.
WINDOW_NIGHTS = 14
# How long a line must have stood as it is before a box score is asked about
# it. The batch that stores a night and the next one are about 24 hours apart,
# so this is the second batch after the line was last written.
AT_REST = timedelta(hours=42)
# A line written again this long after it was first stored was corrected, not
# stored: the night's own read writes each line once.
STORED_WITHIN = timedelta(hours=1)
# Games one source is asked for in a night. A usual night has none to ask
# about; this is the ceiling for a night when a feed is broken league-wide.
MAX_GAMES_READ = 8
# Seconds one box score request may take.
READ_TIMEOUT = 10
# Numbers a box score's line may have differently from the stored line, beside
# the ones it settles, and still be taken for the same player's game. ESPN's
# athletes are matched to ours by an id a name match once gave the player row.
OTHER_DIFFERENCES_ALLOWED = 2

# The sources, by the name the logs give them.
NBA_BOX_SCORE = "nba"
ESPN_BOX_SCORE = "espn"

# What a box score source is, to the rules: the player's numbers in the game a
# line is for, or None when the source cannot say (no such game, not final, he
# is not in it, not read tonight).
BoxLine = Callable[["Book", "Line"], Optional[Mapping[str, int]]]


@dataclass
class Line:
    """A stored game line, as the pass reads it and leaves it."""

    id: int
    game_id: Optional[str]
    game_date: date
    stats: dict[str, int]
    # stat -> the game log's number, for each stat held at a box score's (`game_log_says`).
    note: dict[str, int]
    created_at: datetime
    updated_at: datetime
    # `updated_at` as the row had it when it was read. The pass moves
    # `updated_at`; the row is stored again only if nothing else has written
    # it in between (`store`).
    read_at: datetime = field(init=False)

    def __post_init__(self) -> None:
        self.read_at = self.updated_at


@dataclass(frozen=True)
class SeasonRow:
    as_of_date: date
    gp: int
    totals: Mapping[str, int]


@dataclass
class Book:
    """One player's season: his rows oldest first, his regular-season lines, and the gap between them."""

    player_id: int
    rows: Sequence[SeasonRow]
    lines: Sequence[Line]
    # stat -> newest row minus the lines, kept current as lines are rewritten.
    gap: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class Rewrite:
    """A line to store again. `source` is the box score it took numbers from; None when it gave them back."""

    player_id: int
    line: Line
    # stat -> (was, now). Empty when only a stale note was dropped.
    changed: Mapping[str, tuple[int, int]]
    source: Optional[str] = None


@dataclass(frozen=True)
class Step:
    """The games between two season rows, and what their lines are off the total's step by."""

    book: Book
    played: Sequence[Line]
    off: Mapping[str, int]

    @property
    def newest(self) -> date:
        return max(line.game_date for line in self.played)


@dataclass
class Outcome:
    rewrites: list[Rewrite] = field(default_factory=list)
    # Steps no box score accounted for: what was wanted and what each source said.
    unsettled: list[dict] = field(default_factory=list)
    # Steps whose lines were written too recently to ask about yet.
    waiting: int = 0
    compared: int = 0
    with_a_gap: int = 0


def open_book(player_id: int, rows: Sequence[SeasonRow], lines: Sequence[Line]) -> Optional[Book]:
    """The player's book, or None when his newest row and his lines do not count the same games.

    A game one side lacks is another matter (the games check, and the passes
    that go and get it): until it is there, every stat is off by a game's worth
    and says nothing about any one line.
    """
    if not rows or rows[-1].gp != len(lines):
        return None
    newest = rows[-1].totals
    return Book(
        player_id, rows, lines,
        {stat: newest[stat] - sum(line.stats[stat] for line in lines) for stat in STATS},
    )


def _corrected_lately(line: Line, now: datetime) -> bool:
    return now - line.updated_at < AT_REST and line.updated_at - line.created_at > STORED_WITHIN


def release(book: Book, now: datetime) -> list[Rewrite]:
    """Give box score numbers back where the season total has come round to the log.

    A line's stat goes back to the log's number when that brings the lines
    nearer the total than they are. A note for a stat that already holds the
    log's number (a history load wrote the line whole) is dropped with no
    number changed. Not on a night one of his lines has just been corrected:
    the totals may only be a day behind that correction, and the gap it opens
    is not this line's. And never part of a made shot: numbers that would
    leave a line no game can be go back together or stay (the totals moving
    two points on another game looks, for the points alone, like coming round).
    """
    if any(_corrected_lately(line, now) for line in book.lines):
        return []
    released = []
    for line in sorted(book.lines, key=lambda line: line.game_date, reverse=True):
        noted = {stat: logged for stat, logged in line.note.items() if stat in book.gap}
        stale = [stat for stat, logged in noted.items() if line.stats[stat] == logged]
        # What the box score added that the total no longer counts.
        back = {
            stat: logged for stat, logged in noted.items()
            if stat not in stale and abs(book.gap[stat] + line.stats[stat] - logged) < abs(book.gap[stat])
        }
        if _possible(line.stats) and not _possible({**line.stats, **back}):
            back = {}
        if not back and not stale:
            continue
        changed: dict[str, tuple[int, int]] = {}
        for stat, logged in back.items():
            changed[stat] = (line.stats[stat], logged)
            book.gap[stat] += line.stats[stat] - logged
            line.stats[stat] = logged
        for stat in (*back, *stale):
            del line.note[stat]
        line.updated_at = now
        released.append(Rewrite(book.player_id, line, changed))
    return released


def steps(book: Book, since: date) -> Iterator[Step]:
    """Each pair of season rows from `since` on whose lines do not add up to the total's step, newest first."""
    for index in range(len(book.rows) - 1, -1, -1):
        row = book.rows[index]
        if row.as_of_date < since:
            return
        before = book.rows[index - 1] if index else None
        played = [
            line for line in book.lines
            if line.game_date <= row.as_of_date and (before is None or line.game_date > before.as_of_date)
        ]
        # As many games as the rows say were played between them, or the step
        # is a game's worth of numbers and says nothing about a line.
        if not played or row.gp - (before.gp if before else 0) != len(played):
            continue
        off = {}
        for stat in STATS:
            moved = row.totals[stat] - (before.totals[stat] if before else 0)
            short = moved - sum(line.stats[stat] for line in played)
            if short:
                off[stat] = short
        if off:
            yield Step(book, played, off)


def wanted(step: Step) -> dict[str, int]:
    """The part of a step that closing would bring the lines nearer the season total by."""
    gap = step.book.gap
    return {
        stat: short for stat, short in step.off.items()
        if gap[stat] and (short > 0) == (gap[stat] > 0) and abs(short) <= abs(gap[stat])
    }


def _possible(stats: Mapping[str, int]) -> bool:
    """Whether these numbers can be one player's game."""
    return (
        all(stats[stat] >= 0 for stat in STATS)
        and stats["fg3m"] <= stats["fgm"] <= stats["fga"]
        and stats["fg3m"] <= stats["fg3a"] <= stats["fga"]
        and stats["ftm"] <= stats["fta"]
        and stats["pts"] == 2 * stats["fgm"] + stats["fg3m"] + stats["ftm"]
    )


def settled_by(step: Step, want: Mapping[str, int], box: Sequence[Mapping[str, int]]) -> list[dict[str, int]]:
    """The numbers each of the step's lines takes from this box score: one {stat: number} per line.

    `box` is the box score's line for each of `step.played`, in order. A stat
    is taken when the box score differs from the lines by exactly what the
    total's step is off by; any other difference is the box score and the log
    disagreeing with the total on neither side, and is left. All empty when
    the box score accounts for none of it, and when what it would give is not
    to be trusted: a line that cannot be a game (points without the basket,
    one half of a correction settled and the other not), or a box score line
    so unlike the stored one that it is some other player's.
    """
    taken: list[dict[str, int]] = [{} for _ in step.played]
    for stat, short in want.items():
        if sum(said[stat] - line.stats[stat] for line, said in zip(step.played, box)) != short:
            continue
        for index, (line, said) in enumerate(zip(step.played, box)):
            if said[stat] != line.stats[stat]:
                taken[index][stat] = said[stat]
    for line, said, numbers in zip(step.played, box, taken):
        if not numbers:
            continue
        elsewhere = sum(1 for stat in STATS if stat not in numbers and said[stat] != line.stats[stat])
        if elsewhere > OTHER_DIFFERENCES_ALLOWED or (_possible(line.stats) and not _possible({**line.stats, **numbers})):
            return [{} for _ in step.played]
    return taken


def _take(step: Step, taken: Sequence[Mapping[str, int]], source: str, now: datetime) -> list[Rewrite]:
    """Put a box score's numbers on the step's lines, noting the log's, and bring the gap up to date."""
    rewrites = []
    for line, numbers in zip(step.played, taken):
        if not numbers:
            continue
        changed = {}
        for stat, number in numbers.items():
            changed[stat] = (line.stats[stat], number)
            # The log's number is the one noted first: a line settled twice
            # still says what the log said, not what the last box score did.
            logged = line.note.setdefault(stat, line.stats[stat])
            if logged == number:
                del line.note[stat]
            step.book.gap[stat] -= number - line.stats[stat]
            line.stats[stat] = number
        line.updated_at = now
        rewrites.append(Rewrite(step.book.player_id, line, changed, source))
    return rewrites


def settle(
    books: Sequence[Book],
    since: date,
    now: datetime,
    sources: Sequence[tuple[str, BoxLine]],
) -> Outcome:
    """Apply the rules to these players' books: what to store again, and what stays open.

    Pure but for what the sources do. The books' lines and gaps are left as
    the rewrites make them. Steps are taken newest first across all players, so
    a night that cannot read every box score it wants reads the newest games',
    and an old step no box score settles does not keep a new one waiting.
    """
    outcome = Outcome(compared=len(books))
    ready: list[Step] = []
    for book in books:
        outcome.rewrites.extend(release(book, now))
        if not any(book.gap.values()):
            continue
        outcome.with_a_gap += 1
        for step in steps(book, since):
            if not wanted(step):
                continue
            if any(now - line.updated_at < AT_REST for line in step.played):
                outcome.waiting += 1
                continue
            ready.append(step)

    for step in sorted(ready, key=lambda step: step.newest, reverse=True):
        # Against the gap as it is now: an earlier step may have closed it.
        want = wanted(step)
        if not want:
            continue
        said: dict[str, Any] = {}
        for name, box_line in sources:
            box = [box_line(step.book, line) for line in step.played]
            if any(numbers is None for numbers in box):
                said[name] = None
                continue
            taken = settled_by(step, want, box)
            if any(taken):
                outcome.rewrites.extend(_take(step, taken, name, now))
                break
            said[name] = [{stat: numbers[stat] for stat in want} for numbers in box]
        else:
            outcome.unsettled.append({
                "player_id": step.book.player_id,
                "games": [line.game_id for line in step.played],
                "game_dates": [str(line.game_date) for line in step.played],
                "total_counts": {stat: f"{short:+d}" for stat, short in want.items()},
                "lines": [{stat: line.stats[stat] for stat in want} for line in step.played],
                "box_scores": said,
            })
    return outcome


# ---------------------------------------------------------------------------
# Box scores, a night's worth
# ---------------------------------------------------------------------------


class BoxScores:
    """One source's box scores for a night's pass: each game read once, and only so many games.

    `read(game_id)` returns {NBA player id: {stat: number}} for a final game,
    or None when the source has no final box score for it. A read that raises
    is the same as None for the night and is logged; the next night asks again.
    """

    def __init__(
        self,
        name: str,
        read: Callable[[str], Optional[Mapping[int, Mapping[str, int]]]],
        log,
        limit: int = MAX_GAMES_READ,
    ):
        self.name = name
        self._read = read
        self._log = log
        self._limit = limit
        self._games: dict[str, Optional[Mapping[int, Mapping[str, int]]]] = {}
        self.not_asked = 0

    @property
    def games_read(self) -> int:
        return len(self._games)

    def line(self, book: Book, line: Line) -> Optional[Mapping[str, int]]:
        game_id = line.game_id
        if not game_id:
            # Stored before the schedule had the game: there is no box score to ask for.
            return None
        if game_id not in self._games:
            if len(self._games) >= self._limit:
                self.not_asked += 1
                return None
            try:
                self._games[game_id] = self._read(game_id)
            except Exception as exc:
                self._log.warning(
                    "box_score_unavailable",
                    source=self.name, game_id=game_id, error=f"{type(exc).__name__}: {exc}",
                )
                self._games[game_id] = None
        box = self._games[game_id]
        return box.get(book.player_id) if box else None


def nba_box_score(extractor, game_id: str) -> Optional[dict[int, dict[str, int]]]:
    """The NBA's own box score of a game, {player id: line}; None until it is final. Blocking."""
    game = extractor.get_final_box_score(game_id, timeout=READ_TIMEOUT)
    if game is None:
        return None
    return {line["player_id"]: {stat: line[stat] for stat in STATS} for line in box_score_lines(game)}


def espn_box_score(extractor, game_id: str) -> Optional[dict[int, dict[str, int]]]:
    """ESPN's box score of a game, under NBA player ids; None when ESPN lists no such finished game. Blocking.

    ESPN's athletes are found through nba.players.espn_id. One it has not
    been given yet is left out, and the settlement has no ESPN line for him.
    """
    game = Game.get_or_none(Game.game_id == game_id)
    if game is None:
        return None
    lines = extractor.box_score(game.game_date, {game.home_team_id, game.away_team_id}, timeout=READ_TIMEOUT)
    if not lines:
        return None
    nba_ids = dict(Player.select(Player.espn_id, Player.id).where(Player.espn_id.in_(list(lines))).tuples())
    return {nba_ids[espn_id]: line for espn_id, line in lines.items() if espn_id in nba_ids}


# ---------------------------------------------------------------------------
# The tables
# ---------------------------------------------------------------------------


def load_books(season: str, since: date, night: date) -> list[Book]:
    """The book of every player with a season row dated `since`..`night`. Blocking DB.

    His lines are the ones the season totals count: this season's regular
    season, and a line with no game id (the schedule did not have the game when
    it was written), as the Quality check reads them.
    """
    in_window = (
        PlayerSeasonStats.select(PlayerSeasonStats.player_id)
        .where((PlayerSeasonStats.season == season) & PlayerSeasonStats.as_of_date.between(since, night))
    )
    rows: dict[int, list[SeasonRow]] = {}
    row_query = (
        PlayerSeasonStats.select(
            PlayerSeasonStats.player_id, PlayerSeasonStats.as_of_date, PlayerSeasonStats.gp,
            *(getattr(PlayerSeasonStats, stat) for stat in STATS),
        )
        .where(
            (PlayerSeasonStats.season == season)
            & (PlayerSeasonStats.as_of_date <= night)
            & PlayerSeasonStats.player_id.in_(in_window)
        )
        .order_by(PlayerSeasonStats.player_id, PlayerSeasonStats.as_of_date)
        .tuples()
    )
    for player_id, as_of_date, gp, *totals in row_query:
        rows.setdefault(player_id, []).append(SeasonRow(as_of_date, gp, dict(zip(STATS, totals))))
    if not rows:
        return []

    lines: dict[int, list[Line]] = {}
    line_query = (
        PlayerGameStats.select(
            PlayerGameStats.player_id, PlayerGameStats.id, PlayerGameStats.game_id,
            PlayerGameStats.game_date, PlayerGameStats.game_log_says,
            PlayerGameStats.created_at, PlayerGameStats.updated_at,
            *(getattr(PlayerGameStats, stat) for stat in STATS),
        )
        .where(
            PlayerGameStats.player_id.in_(list(rows))
            & PlayerGameStats.game_date.between(date(start_year(season), 8, 1), night)
            & (
                PlayerGameStats.game_id.is_null()
                | PlayerGameStats.game_id.startswith(REGULAR_SEASON_PREFIX + season[2:4])
            )
        )
        .order_by(PlayerGameStats.player_id, PlayerGameStats.game_date)
        .tuples()
    )
    for player_id, line_id, game_id, game_date, note, created_at, updated_at, *stats in line_query:
        lines.setdefault(player_id, []).append(
            Line(line_id, game_id, game_date, dict(zip(STATS, stats)), dict(note or {}), created_at, updated_at)
        )

    books = (open_book(player_id, held, lines.get(player_id, [])) for player_id, held in rows.items())
    return [book for book in books if book is not None]


class LineChanged(RuntimeError):
    """A line was written by something else between the pass reading it and storing it."""

    def __init__(self, rewrite: Rewrite):
        super().__init__(f"game line {rewrite.line.id} was written while its box score was being read")
        self.rewrite = rewrite


def store(rewrite: Rewrite, run_id, now: datetime) -> None:
    """Write one line as the pass left it: its numbers, the fantasy points they make, and its note. Blocking DB.

    Only the row the pass read. The box scores are read between the two, and a
    run of the game stats by hand is not kept out by the season run's lock: a
    line it wrote meanwhile has numbers the fantasy points here were not made
    from, and a gap that was worked out without them. Every writer of a line
    moves `updated_at`, so a row that no longer has the one read raises
    `LineChanged`.
    """
    line = rewrite.line
    stored = (
        PlayerGameStats.update(
            **{stat: line.stats[stat] for stat in rewrite.changed},
            fpts=calculate_fantasy_points(line.stats),
            game_log_says=line.note or None,
            pipeline_run_id=run_id,
            updated_at=now,
        )
        .where((PlayerGameStats.id == line.id) & (PlayerGameStats.updated_at == line.read_at))
        .execute()
    )
    if not stored:
        raise LineChanged(rewrite)


def settle_from_box_scores(ctx, season: str, night: date, sources: Sequence[BoxScores]) -> Outcome:
    """The night's pass: read the season's books, apply the rules, store and say what changed. Blocking."""
    now = datetime.utcnow()
    since = night - timedelta(days=WINDOW_NIGHTS - 1)
    outcome = settle(load_books(season, since, night), since, now, [(source.name, source.line) for source in sources])

    named = {rewrite.player_id for rewrite in outcome.rewrites} | {step["player_id"] for step in outcome.unsettled}
    names = dict(Player.select(Player.id, Player.name).where(Player.id.in_(list(named))).tuples()) if named else {}

    # Together or not at all: a pass that fails halfway leaves the lines as
    # they were, and the logs below say only what was stored. A line written
    # under the pass puts the whole night off: the books were read before it,
    # and tomorrow's are read after.
    try:
        with db.atomic():
            for rewrite in outcome.rewrites:
                store(rewrite, ctx.run_id, now)
    except LineChanged as changed:
        ctx.log.warning(
            "box_score_settlement_put_off",
            reason="a game line was written while the box scores were being read",
            player_id=changed.rewrite.player_id,
            game_id=changed.rewrite.line.game_id,
            rewrites_not_stored=len(outcome.rewrites),
        )
        outcome.rewrites = []
    for rewrite in outcome.rewrites:
        ctx.increment_records()
        ctx.log.info(
            "game_line_settled_from_box_score" if rewrite.source else "game_line_back_to_game_log",
            player_id=rewrite.player_id,
            player=names.get(rewrite.player_id),
            game_id=rewrite.line.game_id,
            game_date=str(rewrite.line.game_date),
            box_score=rewrite.source,
            changed={stat: f"{was} -> {number}" for stat, (was, number) in rewrite.changed.items()},
            game_log_says=rewrite.line.note or None,
        )
    for step in outcome.unsettled:
        ctx.log.warning("game_line_gap_not_settled", player=names.get(step["player_id"]), **step)
    ctx.log.info(
        "box_score_settlement_done",
        season=season,
        since=str(since),
        through=str(night),
        players=outcome.compared,
        with_a_gap=outcome.with_a_gap,
        waiting=outcome.waiting,
        settled=sum(1 for rewrite in outcome.rewrites if rewrite.source),
        back_to_log=sum(1 for rewrite in outcome.rewrites if not rewrite.source),
        not_settled=len(outcome.unsettled),
        box_scores_read={source.name: source.games_read for source in sources},
        box_scores_not_asked={source.name: source.not_asked for source in sources if source.not_asked},
    )
    return outcome
