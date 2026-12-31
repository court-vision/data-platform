"""
Live Game Stats Pipeline

Reads the live box score of the games it is told to, and writes the players'
current lines to nba.live_player_stats and one score snapshot a game to
nba.live_game_score_snapshots. gofer decides when: every 5 seconds for each
game from a little before its tip until it is stored.

A game's clock, period, status and score are its box score's. The NBA's
scoreboard file isn't read: it moves about once in ten minutes (the median gap
between changes was 600 s in every game of 2026-11-09, while the box scores
changed on nearly every 10 s read), and the box score says first that a game has
tipped and that it is final. A game's box score file appears 25 to 30 minutes
before its tip.

The box scores are read together and each game is written in three statements
(its snapshot, a read of its players, its lines). One after another, with three
statements a player, a run took about 8 s on an 8-game night.

Which games there are, how each one stands and when to read it are not its
business: see services/steps/live_games.py and gofer's clock.
"""

import contextvars
import time
from collections.abc import Collection, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from datetime import date, datetime, timezone
from typing import NamedTuple

from core.settings import settings
from db.base import db
from cv_core.db.models.nba import Player, LivePlayerStats, LiveGameScoreSnapshot
from cv_core.db.models.nba.games import Game, season_for, season_type_for
from cv_core.db.models.nba.live_game_score_snapshots import LatestSnapshot, clock_seconds
from pipelines.availability import record_boxscore
from pipelines.base import BasePipeline
from pipelines.config import PipelineConfig, PipelineCategory
from pipelines.context import PipelineContext
from sources import NBAApiExtractor
from services.facts.game_logs import LOADED_SEASON_TYPES, STAT_COLUMNS
from services.facts.transformers import calculate_fantasy_points, normalize_name
from services.facts.transformers.minutes import seconds_played


# Which of a night's games already have their final box score stored.
#
# A game is settled when none of its rows is still live and a *successful* run
# stored its box score at least `settle` minutes after the game went final (the
# last time: a final taken back after a buzzer review starts the margin again).
# A row carries the id of the last run that upserted it, and that run's
# snapshot of the game (recorded with the rows, from the same box score) says
# when that was and that the game was final by then. Row timestamps cannot
# answer this: the finalize_* helpers mark rows final and touch `last_updated`
# without reading a box score, so a game whose last box-score read was
# mid-fourth can look final and freshly written.
#
# The query starts from the rows' writers (a run or two per game), not from the
# snapshots: only the newest writer's id survives on a row, so walking a night
# of snapshots to find it took 2.9 s on 2026-10-12's 6,884 snapshot rows.
#
# The last step joins stored_final and open_games rather than asking EXISTS of
# each per game. Correlated, the planner prices those subqueries once per
# estimated game (200, its default for a CTE's distinct values), which put the
# plan at a cost of 102,576 on 2026-10-12's data: over prod's jit_above_cost of
# 100,000, so every call paid about 58 ms of LLVM compilation and took 70-115
# ms. Joined, the plan costs 862, compiles nothing and runs in 10-15 ms
# (EXPLAIN ANALYZE, TIMING OFF) on the same data, returning the same rows. Its
# cost grows with the night's snapshots, linearly now, so a 15-game slate stays
# far under the threshold; tests/integration/test_live_stats_settled.py holds
# it there. (Polled every 5 s while games are on, a night has three times the
# snapshots it had at 15 s: that test's five-game night costs 4,976 at 5 s,
# 1,673 at 15 s and 847 at 30, so a fifteen-game night is some 15,000.)
#
# `open_rows` is any row of the date not yet final, whichever game it is for. Which
# games make the night isn't known here: one that no run has read has no rows, and one
# that was moved to another day keeps the snapshots it had. Whoever asks whether the
# night is over says its games (`StoredFinalGames.holds`).
STORED_FINAL_GAMES_SQL = """
    WITH snaps AS (
        SELECT game_id, game_status, captured_at, pipeline_run_id
        FROM nba.live_game_score_snapshots
        WHERE game_date = %(game_date)s
    ),
    last_in_play AS (
        SELECT game_id, MAX(captured_at) FILTER (WHERE game_status <> 3) AS at
        FROM snaps
        GROUP BY game_id
    ),
    went_final AS (
        SELECT s.game_id, MIN(s.captured_at) AS final_at
        FROM snaps s
        JOIN last_in_play p ON p.game_id = s.game_id
        WHERE s.game_status = 3
          AND (p.at IS NULL OR s.captured_at > p.at)
        GROUP BY s.game_id
    ),
    writers AS (
        SELECT DISTINCT game_id, pipeline_run_id
        FROM nba.live_player_stats
        WHERE game_date = %(game_date)s
    ),
    stored_final AS (
        SELECT DISTINCT w.game_id
        FROM writers w
        JOIN snaps s
          ON s.game_id = w.game_id AND s.pipeline_run_id = w.pipeline_run_id
        JOIN went_final f ON f.game_id = w.game_id
        JOIN nba.pipeline_runs r ON r.id = w.pipeline_run_id
        WHERE s.game_status = 3
          AND s.captured_at >= f.final_at + make_interval(mins => %(settle_minutes)s)
          AND r.status = 'success'
    ),
    open_games AS (
        SELECT DISTINCT game_id
        FROM nba.live_player_stats
        WHERE game_date = %(game_date)s
          AND game_status <> 3
    )
    SELECT g.game_id,
           sf.game_id IS NOT NULL AND o.game_id IS NULL AS settled,
           EXISTS (SELECT 1 FROM open_games) AS open_rows
    FROM (SELECT DISTINCT game_id FROM snaps) g
    LEFT JOIN stored_final sf ON sf.game_id = g.game_id
    LEFT JOIN open_games o ON o.game_id = g.game_id
"""


class StoredFinalGames(NamedTuple):
    """The night as `nba.live_player_stats` has it; see STORED_FINAL_GAMES_SQL."""

    settled: frozenset[str]
    open_rows: bool

    def holds(self, games: Collection[str]) -> bool:
        """Every one of these games, the night's, is settled and no row of the date is still live."""
        return bool(games) and self.settled.issuperset(games) and not self.open_rows


def stored_final_games(
    game_date: date, settle_minutes: int | None = None
) -> StoredFinalGames:
    """Read which of `game_date`'s games need no more box-score reads. Blocking DB."""
    if settle_minutes is None:
        settle_minutes = settings.live_stats_settle_minutes
    rows = db.execute_sql(
        STORED_FINAL_GAMES_SQL,
        {"game_date": game_date, "settle_minutes": settle_minutes},
    ).fetchall()
    return StoredFinalGames(
        settled=frozenset(game_id for game_id, settled, _ in rows if settled),
        open_rows=any(open_rows for _, _, open_rows in rows),
    )


def stored_state(teams: tuple[str, str] | None, latest: LatestSnapshot | None) -> dict:
    """A game as the tables have it, in a snapshot's shape: its newest snapshot, or 0-0 and scheduled without one."""
    home_team, away_team = teams or ("", "")
    state = {"home_team": home_team, "away_team": away_team,
             "home_score": 0, "away_score": 0, "period": None, "game_clock": None, "game_status": 1}
    if latest is not None:
        state.update(game_status=latest.game_status, period=latest.period, game_clock=latest.game_clock,
                     home_score=latest.home_score, away_score=latest.away_score)
    return state


def game_state(stored: Mapping, box: Mapping) -> dict:
    """A game as this poll has it, in a snapshot's shape (LiveGameScoreSnapshot.record_snapshot).

    The box score's word wherever it has one, what is stored for the rest. Each
    field is taken on its own presence, bar the two scores, which only go
    together: one team's points from each would be a margin neither of them had.
    The status can go back: a final taken back after a review is in play again.
    """
    state = dict(stored)
    if box.get("gameStatus") in (1, 2, 3):
        state["game_status"] = box["gameStatus"]
    if isinstance(box.get("period"), int):
        state["period"] = box["period"]
    if isinstance(box.get("gameClock"), str):
        state["game_clock"] = box["gameClock"]
    home, away = box.get("homeTeam") or {}, box.get("awayTeam") or {}
    if isinstance(home.get("score"), int) and isinstance(away.get("score"), int):
        state["home_score"], state["away_score"] = home["score"], away["score"]
    for side, team in (("home_team", home), ("away_team", away)):
        if team.get("teamTricode"):
            state[side] = team["teamTricode"]
    return state


# How long a period is, in seconds
REGULATION_PERIOD, OVERTIME = 12 * 60, 5 * 60


def _being_played(state: Mapping) -> bool:
    """Whether the clock of a period has started and not run out. The box score also marks five a side before the tip
    (the starters), after the final, and through each break: whoever was on when the period ended, while the clock says
    0:00 and then all of the next period. Nobody is on the court then."""
    left = clock_seconds(state.get("game_clock"))
    whole = REGULATION_PERIOD if (state.get("period") or 0) <= 4 else OVERTIME
    return state["game_status"] == 2 and left is not None and 0 < left < whole


def box_score_lines(box: Mapping, appearances: bool = False) -> list[dict]:
    """The stat line of every player in a box score who has played: `player_id`, `name`, `min`, `fpts` and the stats,
    and whether the box score has him on the court (`on_court`).

    With `appearances`, a player the box score marks as played (`played` "1") with no time on the
    clock is kept too, with `min` 0: the game log's rule (a player sent on for a dead ball has
    played a game to the NBA), which is what the game log's final lines follow.
    """
    lines = []
    for team in ("homeTeam", "awayTeam"):
        for player_data in (box.get(team) or {}).get("players") or []:
            # Only players who are active (dressed for the game). The inactive
            # ones, and why, go to the availability log (_record_availability).
            if player_data.get("status", "") != "ACTIVE":
                continue

            stats_raw = player_data.get("statistics", {})
            minutes_str = stats_raw.get("minutesCalculated", "PT00M00.00S")

            # Skip only a player who has not played. `minutesCalculated` is
            # whole minutes ("PT00M" for a 40-second appearance), so the
            # question goes to `minutes`, which keeps the seconds
            # ("PT00M40.00S"). Same rule as player_game_stats, so live and
            # settled agree about who played; the row is stored with `min` 0.
            seconds = seconds_played(stats_raw.get("minutes") or minutes_str)
            if seconds <= 0 and not (appearances and str(player_data.get("played") or "").strip() == "1"):
                continue

            player_id = player_data.get("personId")
            if not player_id:
                continue

            # Stats dict matching calculate_fantasy_points' signature.
            player_stats = {
                "pts": int(stats_raw.get("points", 0)),
                "reb": int(stats_raw.get("reboundsTotal", 0)),
                "ast": int(stats_raw.get("assists", 0)),
                "stl": int(stats_raw.get("steals", 0)),
                "blk": int(stats_raw.get("blocks", 0)),
                "tov": int(stats_raw.get("turnovers", 0)),
                "fgm": int(stats_raw.get("fieldGoalsMade", 0)),
                "fga": int(stats_raw.get("fieldGoalsAttempted", 0)),
                "fg3m": int(stats_raw.get("threePointersMade", 0)),
                "fg3a": int(stats_raw.get("threePointersAttempted", 0)),
                "ftm": int(stats_raw.get("freeThrowsMade", 0)),
                "fta": int(stats_raw.get("freeThrowsAttempted", 0)),
            }
            lines.append(
                {
                    "player_id": int(player_id),
                    "name": f"{player_data.get('firstName', '')} {player_data.get('familyName', '')}".strip(),
                    "fpts": calculate_fantasy_points(player_stats),
                    # Whole minutes, truncated, from the same field. Read off
                    # `minutesCalculated`, every row of 2026-10-20 was stored
                    # with `min` 0 (Paul George: 38 points, 30 minutes in the
                    # game log), while `minutes` told each of them apart from
                    # a DNP.
                    "min": int(seconds // 60),
                    **player_stats,
                    "on_court": str(player_data.get("oncourt") or "").strip() == "1",
                }
            )
    return lines


def ensure_players(names: Mapping[int, str]) -> int:
    """Give each of these players an nba.players row under this name. Blocking DB.

    What `Player.upsert_player(player_id, name)` does for one player (create
    him, or rename him when the name differs), for a game's worth at once: one
    read, and a write only for a player who is new or renamed, which on nearly
    every poll is nobody. Returns how many were written.
    """
    if not names:
        return 0
    known = dict(Player.select(Player.id, Player.name).where(Player.id.in_(list(names))).tuples())
    now = datetime.utcnow()
    rows = [
        {
            "id": player_id,
            "name": name,
            "name_normalized": normalize_name(name),
            "created_at": now,
            "updated_at": now,
        }
        # In id order, so two writers of the same players lock them the same way round.
        for player_id, name in sorted(names.items())
        if known.get(player_id) != name
    ]
    if rows:
        (
            Player.insert_many(rows)
            .on_conflict(
                conflict_target=[Player.id],
                preserve=[Player.name, Player.name_normalized, Player.updated_at],
            )
            .execute()
        )
    return len(rows)


def store_game(game_id: str, game_date: date, state: Mapping, lines: list[dict], run_id) -> int:
    """Write one game's poll: its snapshot and its players' lines. Blocking DB; returns the lines written.

    `state` is the game from `game_state` and `lines` its box score's
    (`box_score_lines`). One transaction, so the snapshot is the game as its
    lines had it and a reader never sees one without the other: the snapshot
    is the time series behind the margin chart, and with the run id on the
    lines it is what tells a settled game (STORED_FINAL_GAMES_SQL).
    """
    with db.atomic():
        LiveGameScoreSnapshot.record_snapshot(
            game_id=game_id,
            game_date=game_date,
            game_meta=state,
            pipeline_run_id=run_id,
        )
        # The Player dimension rows the lines point at (a live box score has no ESPN id).
        ensure_players({line["player_id"]: line["name"] for line in lines})
        return LivePlayerStats.upsert_lines(
            game_id,
            [
                {
                    **line,
                    "game_date": game_date,
                    "period": state.get("period") or None,
                    "game_clock": state.get("game_clock") or None,
                    "game_status": state["game_status"],
                    "on_court": line["on_court"] and _being_played(state),
                }
                for line in lines
            ],
            pipeline_run_id=run_id,
        )


# The game log gets a game's lines the moment its box score is final, not the next morning, so
# what reads the game log (the pricing engine first) moves on as each game ends. The night's
# box-score batch still stores the NBA's game log over them (PlayerGameLogs, with its corrections),
# and a line that batch wrote is never written over from here. The endpoint's answer says when a
# line was last written (`night.lines_at`), which is what gofer's clock pokes the pricing engine on.
LIVE_STATS_PIPELINE = "live_game_stats"
# What a game-log line holds that a final box score says
FINAL_LINE_KEYS = ("min", "fpts", *STAT_COLUMNS)

# The players' lines for the game, and any of its date stored with no game (a batch line written
# before nba.games had the game, which the batch's next run promotes in place). Locked for the
# write: another writer's line cannot land between this read and it.
FINAL_LINES_SQL = f"""
    SELECT s.player_id, s.team_id, {", ".join(f"s.{k}" for k in FINAL_LINE_KEYS)}, r.pipeline_name
    FROM nba.player_game_stats s
    LEFT JOIN nba.pipeline_runs r ON r.id = s.pipeline_run_id
    WHERE s.player_id = ANY(%s) AND (s.game_id = %s OR (s.game_id IS NULL AND s.game_date = %s))
    ORDER BY s.player_id
    FOR UPDATE OF s
"""
# This run's own line moved: its row is locked, so nothing else has written it since
UPDATE_FINAL_LINE_SQL = f"""
    UPDATE nba.player_game_stats SET team_id = %s, {", ".join(f"{k} = %s" for k in FINAL_LINE_KEYS)},
        pipeline_run_id = %s, updated_at = %s
    WHERE player_id = %s AND game_id = %s
"""
# A new line: should another writer's land first, it wins and this one is not written
INSERT_FINAL_LINE_SQL = f"""
    INSERT INTO nba.player_game_stats (player_id, team_id, game_id, game_date, season, season_type,
        {", ".join(FINAL_LINE_KEYS)}, pipeline_run_id, created_at, updated_at)
    VALUES (%s, %s, %s, %s, %s, %s, {", ".join(["%s"] * len(FINAL_LINE_KEYS))}, %s, %s, %s)
    ON CONFLICT DO NOTHING
"""


def box_score_teams(box: Mapping) -> dict[int, str]:
    """Each player of a box score and the team he is listed under (its tricode, as nba.teams has it)."""
    out: dict[int, str] = {}
    for side in ("homeTeam", "awayTeam"):
        team = box.get(side) or {}
        tricode = team.get("teamTricode")
        if not tricode:
            continue
        for player_data in team.get("players") or []:
            if player_data.get("personId"):
                out[int(player_data["personId"])] = tricode
    return out


def store_final_lines(game_id: str, game_date: date, lines: list[dict], teams: Mapping[int, str], run_id) -> int:
    """Write a final box score's lines into the game log (nba.player_game_stats); returns the
    lines written. Blocking DB.

    Only a line that is new or that moved since this run last wrote it: a final box score is read
    again on every run until its game settles, and an unchanged read writes nothing. A
    line the night's batch (or any other writer) stored stays as it is, the game's or one of its
    date with no game, and the check holds to the write (the rows are locked, and a new line gives
    way to one written first). A game the season does not load (preseason, the All-Star game) or
    nba.games does not have yet is left to the batch.
    """
    if season_type_for(game_id) not in LOADED_SEASON_TYPES:
        return 0
    if not Game.select().where(Game.game_id == game_id).exists():
        return 0
    placed = [line for line in lines if teams.get(line["player_id"]) is not None]
    if not placed:
        return 0
    ensure_players({line["player_id"]: line["name"] for line in placed})
    season, season_type = season_for(game_id), season_type_for(game_id)
    now = datetime.utcnow()
    written = 0
    with db.atomic():
        have: dict[int, list[tuple]] = {}
        for row in db.execute_sql(FINAL_LINES_SQL, ([line["player_id"] for line in placed], game_id, game_date)):
            have.setdefault(row[0], []).append(row)
        for line in placed:
            pid, team = line["player_id"], teams[line["player_id"]]
            stats = [int(line[k]) for k in FINAL_LINE_KEYS]
            stored = have.get(pid, [])
            if any(row[-1] != LIVE_STATS_PIPELINE for row in stored):
                continue                        # the batch's line, or another writer's: it stands
            if stored:
                if any(row[1] == team and list(row[2:-1]) == stats for row in stored):
                    continue
                db.execute_sql(UPDATE_FINAL_LINE_SQL, (team, *stats, run_id, now, pid, game_id))
            else:
                cursor = db.execute_sql(INSERT_FINAL_LINE_SQL, (
                    pid, team, game_id, game_date, season, season_type, *stats, run_id, now, now))
                if cursor.rowcount == 0:
                    continue                    # another writer's line landed first: it stands
            written += 1
    return written


class LiveGameStatsPipeline(BasePipeline):
    """
    Fetch in-progress game box scores from NBA API live endpoints.

    This pipeline:
    1. Fetches the live BoxScore of each game it is asked for, together
       (`options["games"]`, game ids; without it, tonight's that aren't stored)
    2. For each game, appends a score snapshot and upserts the line of each
       player who has played into nba.live_player_stats
    3. For a final game, writes its lines into the game log too
       (`store_final_lines`)

    Records are continuously overwritten on each poll — this table is a
    snapshot of current game state, not a historical record.
    """

    config = PipelineConfig(
        name="live_game_stats",
        display_name="Live Game Stats",
        description="Fetches in-progress game box scores from NBA API live endpoints",
        target_table="nba.live_player_stats",
        category=PipelineCategory.LIVE,
        trigger_slug="live-stats",
    )

    def __init__(self):
        super().__init__()
        self.nba_extractor = NBAApiExtractor()

    def execute(self, ctx: PipelineContext) -> None:
        """Execute the live game stats pipeline."""
        # The night the trigger endpoint read, so the rows this writes carry
        # the same date the API asks for when it reads them back.
        game_date = ctx.game_date()
        slate = {game.game_id: (game.home_team_id, game.away_team_id) for game in Game.get_games_on_date(game_date)}
        games = ctx.options.get("games")
        if games is None:
            stored = stored_final_games(game_date).settled
            games = [game_id for game_id in slate if game_id not in stored]

        ctx.log.info("live_stats_start", game_date=str(game_date), games=games)

        # Clean up stale records from previous game days.
        # Without this, old final-game records persist and get picked up by
        # the live matchup endpoint, causing double-counting against the
        # already-settled daily_matchup_scores baseline.
        deleted = (
            LivePlayerStats
            .delete()
            .where(LivePlayerStats.game_date < game_date)
            .execute()
        )
        if deleted:
            ctx.log.info("live_stats_cleanup", deleted_count=deleted, game_date=str(game_date))

        # A past night keeps its in-play and final score snapshots: they are
        # the margin line of each game's sheet once the night is over (the
        # backend's GET /v1/games/{date}/{game_id}). Only the pre-tip polls go,
        # 0-0 each and most of a night's rows: 870 of the 1,201 for the 9:30 PM
        # game of 2026-10-20, whose slate first tipped at 3 PM.
        LiveGameScoreSnapshot.delete().where(
            (LiveGameScoreSnapshot.game_date < game_date)
            & (LiveGameScoreSnapshot.game_status == 1)
        ).execute()

        # Each game as the tables have it before this run.
        latest = LiveGameScoreSnapshot.latest_by_game({*slate, *games})

        # Every box score read, with whether its game has tipped, for the
        # availability log (see _record_availability).
        read: dict[str, tuple[dict, bool]] = {}
        first_error: Exception | None = None

        started = time.monotonic()
        with closing(self._read_box_scores(games)) as box_scores:
            for game_id, box, error in box_scores:
                if error is not None:
                    # One game's read has failed for good (the extractor has
                    # already retried it). The others are still stored; the run
                    # fails once they are, so nothing it wrote counts as settled.
                    ctx.log.warning(
                        "live_box_score_failed",
                        game_id=game_id,
                        error=f"{type(error).__name__}: {error}",
                    )
                    first_error = first_error or error
                    continue

                stored = stored_state(slate.get(game_id), latest.get(game_id))
                if not box:
                    if stored["game_status"] == 1:      # the file isn't up yet
                        ctx.increment_skipped(1, "not_started")
                    else:
                        ctx.increment_failed(1, "live_box_score_unavailable")
                        ctx.log.warning("live_box_score_skip", game_id=game_id, game_status=stored["game_status"])
                    continue

                state = game_state(stored, box)
                lines = box_score_lines(box)
                written = store_game(game_id, game_date, state, lines, ctx.run_id)
                ctx.increment_records(written)
                read[game_id] = (box, state["game_status"] >= 2)
                if state["game_status"] == 3:
                    try:
                        final = store_final_lines(game_id, game_date, box_score_lines(box, appearances=True),
                                                  box_score_teams(box), ctx.run_id)
                    except Exception as e:
                        # The run fails, so the game does not settle and the next run tries again
                        ctx.log.warning("live_final_lines_failed", game_id=game_id, error=f"{type(e).__name__}: {e}")
                        first_error = first_error or e
                    else:
                        if final:
                            ctx.log.info("live_final_lines_stored", game_id=game_id, lines=final)
        games_seconds = time.monotonic() - started
        self._open_night(ctx, game_date, {
            game_id: teams for game_id, teams in slate.items() if game_id not in latest and game_id not in read})

        # In the order asked, whichever read came back first.
        self._record_availability(
            ctx, game_date, [(game_id, *read[game_id]) for game_id in games if game_id in read]
        )

        ctx.log.info(
            "live_stats_complete",
            game_date=str(game_date),
            records_processed=ctx.records_processed,
            box_scores_read=len(read),
            games_seconds=round(games_seconds, 3),
        )

        if first_error is not None:
            raise first_error

    def _read_box_scores(
        self, game_ids: list[str]
    ) -> Iterator[tuple[str, dict | None, Exception | None]]:
        """Each game's live box score as it arrives: (game_id, box score or None, why the read failed or None).

        Read `settings.live_box_score_workers` at a time, so a night's box
        scores take about as long as the slowest of them, and one slow file
        holds up no other game's write. Only the reads leave this thread: they
        touch no database, and every write stays with the caller, on the
        thread whose connection it is. With one worker, or one game, they are
        read in turn right here.
        """
        read = self.nba_extractor.get_live_box_score
        workers = min(settings.live_box_score_workers, len(game_ids))
        if workers <= 1:
            for game_id in game_ids:
                try:
                    yield game_id, read(game_id), None
                except Exception as error:
                    yield game_id, None, error
            return

        readers = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="live-box-score")
        try:
            # Each read in a copy of this thread's context, for the log fields bound to it.
            reads = {
                readers.submit(contextvars.copy_context().run, read, game_id): game_id
                for game_id in game_ids
            }
            for done in as_completed(reads):
                try:
                    yield reads[done], done.result(), None
                except Exception as error:
                    yield reads[done], None, error
        finally:
            # Nothing is waited for: by here every read is in, or the caller has
            # failed and no longer wants them.
            readers.shutdown(wait=False, cancel_futures=True)

    @staticmethod
    def _open_night(ctx: PipelineContext, game_date: date, unseen: Mapping[str, tuple[str, str]]) -> None:
        """Give each of the night's games that has no snapshot its first one, 0-0: from the night's first run on,
        the sheet and the screens have every game of it, also those nobody reads for hours yet."""
        with db.atomic():
            for game_id, teams in unseen.items():
                LiveGameScoreSnapshot.record_snapshot(
                    game_id=game_id, game_date=game_date, game_meta=stored_state(teams, None),
                    pipeline_run_id=ctx.run_id,
                )

    @staticmethod
    def _record_availability(ctx: PipelineContext, game_date: date, boxes: list[tuple[str, dict, bool]]) -> None:
        """Hand the box scores read this poll to the availability log
        (pipelines/availability.py): who is inactive and why, which the lines
        leave out, so a DNP is on record for the post-game view, and from the tip
        each listed player's final word. A poll that changes nothing writes nothing.

        Never fails the run: a write error costs this poll's capture, and the next
        poll hands over the same box scores.
        """
        if not boxes:
            return
        try:
            result = record_boxscore(game_date, boxes, now=datetime.now(timezone.utc), run_id=ctx.run_id)
        except Exception as exc:
            ctx.increment_failed(1, "availability_capture_failed")
            ctx.log.warning("live_stats_availability_capture_failed", error=f"{type(exc).__name__}: {exc}")
            return
        if result.reports:
            ctx.log.info(
                "live_stats_availability_captured",
                reports=result.reports,
                verdicts_changed=len(result.changes),
            )
