"""
Analyst Pipeline: the morning's reads (the Live rankings plan, steps 4 and 5).

The live projection cannot read. Each morning, once it and the day's boards
are stored, this asks an AI analyst to read the stored news about a short list
of players and to write down, as inputs to the projection, what a box score
cannot say: how long he is out, whether a role is temporary, whether he is
limited on his way back.

One run, in order:

1. **The screen** (`services.analyst_screen`): fixed rules pick the players
   whose news might say such a thing. A player whose facts are the ones his
   last completed read saw is not read again, and a run reads at most
   `ANALYST_MAX_READS` players, the strongest reasons first. What the rules
   read of the season (what each player usually plays, how many games he has
   missed in a row, who his team's regulars are) is the pricing engine's own
   reading, asked for with the morning it is screened against (step 6c of
   "Facts in Python, processing in Rust": no model runs in this service).
2. **The reads**: one call to the backend per player
   (`services.analyst_client`), a few at a time. The backend owns the model
   call and the month's budget; with the budget used up, or the analyst
   switched off there, nothing more is asked.
3. **The check** (`services.analyst_notes`): a proposal that cites no stored
   item, or sits outside its bounds, is refused. One that passes becomes the
   analyst's note for the player (nba.projection_adjustments, scope
   `analyst`). Every read is logged in nba.analyst_reads with why he was
   picked, what it came to and what it cost.
4. **The projections**: the morning's projection built again, with the
   analyst's notes as the reads left them and without them. A note written by
   hand wins over the analyst's wherever a player has both. The pricing
   engine builds them (services.engine_client; step 6a of "Facts in Python,
   processing in Rust"), from what is stored after the reads: live, the pair
   comes from one read of the tables, and the one everybody sees is written
   under the live projection's own lock (`_publish`), so a note saved in the
   editor while the reads were out is never written over. When the engine
   can't answer, the run fails and the next tick takes it up.
5. **The boards**: the two standard boards built on each (the features service
   values them).

Which of the two everybody sees is `settings.analyst_live` (the plan's step 5):

- **Live**: the projection with its notes replaces the morning's under
  `cv_live`, and the boards built on it replace the day's under `cv`, so a
  note counts from the morning it was written. (The morning's own projection,
  built before the reads, already had the notes standing from earlier days:
  `pipelines/live_projection.py`.) The projection without them is stored
  under `cv_live_shadow`, and its boards under `cv_plain`: what the notes
  moved is the difference between the two, and the plain boards are what
  they can be graded against.
- **In shadow** (`ANALYST_LIVE=false`): nothing a user sees reads any of it.
  The live projection reads the `season` scope alone, the projection with the
  analyst's notes is the one stored under `cv_live_shadow`, and its boards
  under `cv_shadow`.

So `cv_live_shadow` is the projection nobody is shown, whichever that is that
day, and the board source stored beside `cv` says which it was. The
projections editor shows the morning as a digest either way.

gofer's analyst job starts it (`if_due`) when the day's boards are
stored (boards.stored), and its two fallback ticks that morning start it again
until a run has succeeded. Its own boards are written as the analyst's
(`BOARD_WRITER`), so they record no boards.stored and start nothing. A run that
could not ask for its reads, or could not store its boards, fails, and the next
tick picks up where it stopped: the reads that came to an answer are not asked
again.

Counters: a read logged and a projection or board row written are processed
records; a candidate left unread (unchanged, over the cap, out of budget) is a skip; a
read that did not complete is a failed record.
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from time import sleep
from typing import Optional

import pytz
from typestry import backend_jobs, features

from core.locks import LockNotAcquired, pipeline_lock
from cv_core.logging import get_correlation_id
from core.settings import settings
from db.base import db
from cv_core.db.models.nba import AnalystRead, PlayerProjection, ProjectionAdjustment
from cv_core.db.models.nba.analyst_reads import OUTCOME_DECLINED, OUTCOME_FAILED
from cv_core.db.models.nba.daily_rankings import BOARDS, SOURCE_CV, DailyRanking
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.daily_rankings import cv_rows, now_eastern, today_et
from pipelines.live_projection import DAY_TURNS_HOUR_ET, SOURCE, LiveProjectionPipeline, publish, store, stored_on
from services import analyst_inputs, analyst_notes
from services.analyst_client import UNAVAILABLE, ReadResult, analyst_client_from_settings
from services.analyst_screen import Candidate, screen
from services.engine_client import ANALYST, HAND, BuiltMorning, Reading, engine_client_from_settings, stored_rows
from services.live_projection_inputs import LiveInputs, load_inputs
from services.live_projection_shapes import BoxLine
from services.valuation_client import valuation_client_from_settings

NAME = "analyst"
# nba.player_projections: the projection nobody is shown. In shadow that is the live
# one with the analyst's notes applied; live, it is the one without them
SHADOW_SOURCE = "cv_live_shadow"
# nba.daily_rankings: the boards built on it, named for what they are that day
SHADOW_BOARDS = "cv_shadow"                 # with the analyst's notes, while it is in shadow
PLAIN_BOARDS = "cv_plain"                   # without them, once it is live
# Who stores the boards, for the database's boards.stored trigger (backend migration 0071): a
# transaction that says it is the analyst's records no event, so the analyst's own boards don't
# start gofer's analyst job again. `cv` alone can't tell: the morning build writes it too.
BOARD_WRITER = "analyst"
# The second projection is read once, by the boards built on it and the digest beside
# them; the boards are what is graded and are kept for good
SHADOW_KEEP_DAYS = 7
READ_WORKERS = 4
# This many reads in a row that could not be asked end the morning's reads
FAILURES_STOP = 3
# The day's projection (`cv_live`) has one writer at a time: the analyst stores it under
# the live projection's own execution lock, and waits this often and this long for a run
# of that pipeline (a note saved in the editor, a forced run) to finish first
PROJECTION_LOCK = LiveProjectionPipeline.config.name
PUBLISH_ATTEMPTS = 30
PUBLISH_WAIT_SECONDS = 2.0
EASTERN = pytz.timezone("US/Eastern")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class AnalystFailed(RuntimeError):
    """The run could not finish: it is recorded as failed, so the next tick takes it up again."""


@dataclass
class Planned:
    """One read about to be asked for."""

    candidate: Candidate
    body: backend_jobs.AnalystReadReq
    owner_note_id: Optional[int]


def succeeded_on(day: date) -> bool:
    """Whether a run of the analyst has succeeded since `day` began, Eastern."""
    start = EASTERN.localize(datetime.combine(day, time(0))).astimezone(pytz.utc).replace(tzinfo=None)
    return (
        PipelineRun.select()
        .where((PipelineRun.pipeline_name == NAME) & (PipelineRun.status == "success")
               & (PipelineRun.started_at >= start))
        .exists()
    )


def due_reason(season: str, day: date) -> Optional[str]:
    """Why the daily-rankings trigger should not start the analyst now, or None when it should."""
    if not stored_on(season, day):
        return "this morning's live projection is not stored yet"
    if not DailyRanking.stored(day, SOURCE_CV):
        return "this morning's boards are not stored yet"
    if PipelineRun.is_running(NAME):
        return "the analyst is already running"
    if succeeded_on(day):
        return "the analyst has run this morning"
    return None


def prune_shadow(season: str, day: date) -> int:
    return (
        PlayerProjection.delete()
        .where((PlayerProjection.season == season) & (PlayerProjection.source == SHADOW_SOURCE)
               & (PlayerProjection.as_of_date < day - timedelta(days=SHADOW_KEEP_DAYS)))
        .execute()
    )


class AnalystPipeline(BasePipeline):
    """Read the morning's short list, and store the projection and boards its notes make."""

    config = PipelineConfig(
        name=NAME,
        display_name="Analyst",
        description="Reads the news about a short list of players each morning and prices its notes on the "
                    "projection and boards (live, or a second unseen pair while ANALYST_LIVE is false)",
        target_table="nba.analyst_reads",
        category=PipelineCategory.SCHEDULED,
        trigger_slug="analyst",
        cron_job="analyst",             # gofer's analyst job: on boards.stored, and its morning clock
        timeout_seconds=900,
    )

    def __init__(self):
        super().__init__()
        self.client = analyst_client_from_settings()
        self.valuation_client = valuation_client_from_settings()
        self.engine = engine_client_from_settings()

    def execute(self, ctx: PipelineContext) -> None:
        season = settings.nba_season
        day = today_et()
        now_et = now_eastern()
        if now_et.hour < DAY_TURNS_HOUR_ET:
            ctx.increment_skipped(1, "day_over")
            ctx.log.warning("analyst_day_over", today=str(day), hour_et=now_et.hour)
            return
        if not stored_on(season, day):
            # Its reads are of what the live projection assumes: without this morning's there is nothing to read against
            ctx.increment_skipped(1, "no_live_projection")
            ctx.log.info("analyst_no_live_projection", as_of=str(day))
            return

        month = self.client.month(correlation_id=get_correlation_id())
        if not month.available:
            ctx.increment_failed(1, f"backend:{month.reason}")
            raise AnalystFailed(f"the backend could not be asked about the analyst ({month.reason})")
        if not month.enabled:
            ctx.increment_skipped(1, "off")
            ctx.log.info("analyst_off", as_of=str(day))
            return

        inputs = load_inputs(season, day)
        if not inputs.lines or not any(inputs.ahead.values()):
            ctx.log.info("analyst_out_of_season", as_of=str(day), lines=len(inputs.lines))
            return
        # What the screen reads against: the morning on the notes written by hand, as the engine
        # prices it, and the engine's own reading of the season behind it (who plays how much,
        # who has missed how many in a row, each team's regulars). Asked before the reads, so a
        # morning the engine can't build costs none of them
        built = self._morning(ctx, season, day, [HAND], reading=True)
        live = analyst_inputs.projected(built.builds[HAND]["rows"])

        assert built.reading is not None        # asked for: the client hands on no morning without it
        cut_short = self._reads(ctx, inputs, built.reading, live, room=month.room)

        is_live = bool(settings.analyst_live)
        if is_live:
            # Everybody's projection again, now with the notes as the reads left them;
            # the one nobody is shown is the same morning without them
            second, applied = self._publish(ctx, season, day)
        else:
            second = self._morning(ctx, season, day, [ANALYST]).builds[ANALYST]
            applied = second["analyst_notes"]
        store(stored_rows(second, SHADOW_SOURCE, ctx.run_id), season, day, SHADOW_SOURCE)
        pruned = prune_shadow(season, day)
        ctx.increment_records(len(second["rows"]))
        ctx.log.info("analyst_projection_stored", as_of=str(day), live=is_live, players=len(second["rows"]),
                     notes_applied=applied, pruned=pruned)

        if is_live:
            self._boards(ctx, season, day, shadow=False, source=SOURCE_CV)
            self._boards(ctx, season, day, shadow=True, source=PLAIN_BOARDS)
        else:
            self._boards(ctx, season, day, shadow=True, source=SHADOW_BOARDS)
        if cut_short:
            raise AnalystFailed(cut_short)

    # ---- the reads ---------------------------------------------------------------------------

    def _reads(self, ctx: PipelineContext, inputs: LiveInputs, reading: Reading, live, *,
               room: bool) -> Optional[str]:
        """Screen, read and settle. Returns why the reads were cut short, or None."""
        gathered = analyst_inputs.gather(inputs, utc_now())
        candidates = screen(analyst_inputs.subjects(gathered, inputs, reading, live))

        by_player: dict[int, list[BoxLine]] = {}
        wanted = {c.player_id for c in candidates}
        for line in inputs.lines:
            if line.player_id in wanted:
                by_player.setdefault(line.player_id, []).append(line)

        limit = max(int(settings.analyst_max_reads), 0)
        planned: list[Planned] = []
        unchanged = over = 0
        for candidate in candidates:
            pid = candidate.player_id
            body = analyst_inputs.packet(candidate, gathered, inputs, reading, live, by_player.get(pid, ()))
            owner = gathered.owner_notes.get(pid)
            own = analyst_inputs.own_state(gathered.analyst_notes.get(pid), gathered.as_of, inputs.last_played)
            seen = analyst_inputs.fingerprint(body, own, owner.id if owner is not None else None)
            if gathered.fingerprints.get(pid) == seen:
                unchanged += 1
            elif len(planned) >= limit:
                over += 1
            else:
                planned.append(Planned(candidate, body, owner.id if owner is not None else None))
        if unchanged:
            ctx.increment_skipped(unchanged, "unchanged")
        if over:
            ctx.increment_skipped(over, "over_cap")
        ctx.log.info("analyst_screened", as_of=str(gathered.as_of), candidates=len(candidates),
                     unchanged=unchanged, over_cap=over, to_read=len(planned), budget_room=room)
        if not planned:
            return None
        if not room:
            ctx.increment_skipped(len(planned), "budget")
            ctx.log.warning("analyst_budget_reached", unread=len(planned))
            return None

        results, broken_off = self._ask(planned)
        counts: dict[str, int] = {}
        cost = 0
        for plan, result in zip(planned, results):
            if result is None or result.outcome in ("budget", "off"):
                ctx.increment_skipped(1, result.outcome if result is not None else "not_asked")
                continue
            outcome = self._settle(ctx, plan, result, gathered, inputs)
            counts[outcome] = counts.get(outcome, 0) + 1
            cost += result.cost_micros
        ctx.log.info("analyst_reads_done", as_of=str(gathered.as_of), cost_micros=cost, **counts)

        asked = [r for r in results if r is not None]
        tail = 0
        for result in reversed(asked):
            if result.outcome != UNAVAILABLE:
                break
            tail += 1
        if tail >= FAILURES_STOP or (asked and tail == len(asked)):
            return f"the backend could not be asked for the last {tail} reads ({asked[-1].detail})"
        if broken_off is not None:
            # The reads that ended the asking are not always the last in order: one that
            # was already out can come back with an answer after them
            unasked = len(results) - len(asked)
            return (f"the backend could not be asked for {FAILURES_STOP} reads in a row ({broken_off}), "
                    f"and {unasked} were never asked")
        return None

    def _ask(self, planned: list[Planned]) -> tuple[list[Optional[ReadResult]], Optional[str]]:
        """Ask for every planned read, a few at a time, in order. A read comes back
        None when it was never asked: the budget ran out, the analyst was switched
        off, or the backend stopped answering.

        Also returns why, when it was the backend not answering that ended the
        asking: the run has to fail on that whatever came back afterwards, or the
        players never asked about would wait for tomorrow."""
        correlation_id = get_correlation_id()
        stop = threading.Event()
        lock = threading.Lock()
        failures = [0]
        broken_off: list[Optional[str]] = []

        def one(plan: Planned) -> Optional[ReadResult]:
            if stop.is_set():
                return None
            result = self.client.read(plan.body, correlation_id=correlation_id)
            with lock:
                if result.outcome == UNAVAILABLE:
                    failures[0] += 1
                    if failures[0] >= FAILURES_STOP:
                        if not broken_off:
                            broken_off.append(result.detail)
                        stop.set()
                else:
                    failures[0] = 0
                    if result.outcome in ("budget", "off"):
                        stop.set()
            return result

        with ThreadPoolExecutor(max_workers=READ_WORKERS, thread_name_prefix="analyst-read") as pool:
            results = list(pool.map(one, planned))
        return results, (broken_off[0] if broken_off else None)

    def _settle(self, ctx: PipelineContext, plan: Planned, result: ReadResult,
                gathered: analyst_inputs.Gathered, inputs: LiveInputs) -> str:
        """Log one read, and write the note it came to. Returns the read's outcome."""
        pid = plan.candidate.player_id
        own = gathered.analyst_notes.get(pid)
        row = {
            "season": gathered.season, "as_of_date": gathered.as_of, "player": pid,
            "reasons": [r.as_dict() for r in plan.candidate.reasons],
            "model": result.model, "prompt_version": result.prompt_version,
            "input_tokens": result.input_tokens, "output_tokens": result.output_tokens,
            "cost_micros": result.cost_micros, "pipeline_run_id": ctx.run_id,
        }
        own_after = analyst_inputs.own_state(own, gathered.as_of, inputs.last_played)

        if result.outcome != "read" or result.proposal is None:
            if result.outcome == "declined":
                outcome, summary = OUTCOME_DECLINED, "The model declined the request."
            elif result.outcome == UNAVAILABLE:
                outcome, summary = OUTCOME_FAILED, f"The backend could not be asked ({result.detail})."
            else:
                outcome, summary = OUTCOME_FAILED, f"The answer was not a proposal: {result.detail or 'unreadable'}."
            AnalystRead.create(
                **row, outcome=outcome, summary=summary, note=own.id if own is not None else None,
                fingerprint=analyst_inputs.fingerprint(plan.body, own_after, plan.owner_note_id),
            )
            if outcome == OUTCOME_FAILED:
                ctx.increment_failed(1, "unavailable" if result.outcome == UNAVAILABLE else "malformed")
            else:
                ctx.increment_records(1)
            return outcome

        judgment = analyst_notes.judge(
            result.proposal, plan.body, gathered.items.get(pid, ()), gathered.as_of, own, inputs.last_played,
        )
        with db.atomic():
            outcome, note_id = analyst_notes.settle(judgment, pid, gathered.season, own)
            if note_id is None:
                own_after = None
            elif own is None or note_id != own.id:
                own_after = analyst_inputs.own_state(
                    ProjectionAdjustment.get_by_id(note_id), gathered.as_of, inputs.last_played,
                )
            AnalystRead.create(
                **row, outcome=outcome, summary=judgment.summary, note=note_id, disagrees=judgment.disagrees,
                proposal=result.proposal,
                fingerprint=analyst_inputs.fingerprint(plan.body, own_after, plan.owner_note_id),
            )
        ctx.increment_records(1)
        return outcome

    # ---- the projection everybody reads -------------------------------------------------------

    def _morning(self, ctx: PipelineContext, season: str, day: date, kinds: list[features.NotesRead], *,
                 reading: bool = False, inputs: bool = False) -> BuiltMorning:
        """The day's projection as the engine builds it now, once for each of `kinds`,
        with `reading` the season as its model reads it, and with `inputs` what it read. A morning it can't build fails the
        run, and so does one with a build that projects nobody, or a reading that leaves a
        projected player out (the client hands none on): read against, it would screen no
        player, and stored, it would replace the day's snapshot with nothing."""
        built = self.engine.morning(season, day, kinds, correlation_id=get_correlation_id(), reading=reading,
                                    inputs=inputs)
        if not built.available:
            ctx.increment_failed(1, f"engine:{built.reason}")
            raise AnalystFailed(f"the engine could not build the day's projection ({built.reason})")
        return built

    def _publish(self, ctx: PipelineContext, season: str, day: date) -> tuple[features.MorningBuild, int]:
        """Store the day's projection again (`cv_live`), with the notes as the reads left them.

        It is built from what is stored now, not from what the run loaded before its
        reads, and under the live projection's own execution lock. The reads take
        minutes, and a note saved or retired in the projections editor meanwhile has
        already rebuilt the day's snapshot: the morning as it was read before would
        go back over that edit. With the lock held the two writers take turns. A
        rebuild that finds this one going is skipped and tried again (the editor's
        does), and reads these notes when it runs; one already going is waited for.

        What it was built from is stored with it, as the morning's own run does.

        Returns the same morning without the analyst's notes, built by the engine
        from the same read, and how many of the analyst's notes the stored one read."""
        for attempt in range(PUBLISH_ATTEMPTS):
            if attempt:
                sleep(PUBLISH_WAIT_SECONDS)
            try:
                with pipeline_lock(PROJECTION_LOCK):
                    built = self._morning(ctx, season, day, [ANALYST, HAND], inputs=True)
                    noted = built.builds[ANALYST]
                    ctx.increment_records(len(publish(built, ANALYST, season, day, ctx.run_id)))
                    return built.builds[HAND], noted["analyst_notes"]
            except LockNotAcquired:
                continue
        ctx.increment_failed(1, "projection_busy")
        raise AnalystFailed(
            "the day's projection was being rebuilt by another run the whole time, so the notes were not put on it"
        )

    # ---- the boards ----------------------------------------------------------------------------

    def _boards(self, ctx: PipelineContext, season: str, day: date, *, shadow: bool, source: str) -> None:
        """Store, as `source`, the two standard boards built on one of this morning's
        projections: the second one (`shadow`), or the one everybody reads."""
        which = "shadow" if shadow else "live"
        boards = self.valuation_client.daily_boards(correlation_id=get_correlation_id(), shadow=shadow)
        if not boards.available or boards.as_of is None:
            reason = boards.reason or "features_unavailable"
            ctx.increment_failed(1, f"boards:{reason}")
            raise AnalystFailed(f"the features service could not value the {which} boards ({reason})")
        if not boards.in_season:
            ctx.log.info("analyst_boards_out_of_season", as_of=str(boards.as_of), source=source)
            return
        if boards.as_of != day or boards.live_as_of != day:
            # Yesterday's projection, or the blend the boards fall back to: not this morning's notes
            ctx.increment_failed(1, f"boards_not_on_{which}")
            raise AnalystFailed(
                f"the {which} boards were not built on this morning's {which} projection "
                f"(boards for {boards.as_of}, on the projection of {boards.live_as_of}, model {boards.model})"
            )
        if not boards.players:
            # An in-season board always ranks someone: an empty one would replace the
            # day's with nothing (pipelines/daily_rankings.py keeps the day for the same reason)
            ctx.increment_failed(1, "boards:empty_board")
            raise AnalystFailed(f"the {which} boards ranked no players")
        with db.atomic():
            db.execute_sql("SELECT set_config('cv.board_writer', %s, true)", (BOARD_WRITER,))  # SET LOCAL
            written = sum(
                DailyRanking.replace_day(day, boards.season or season, source, board, cv_rows(boards, board),
                                         ctx.run_id)
                for board in BOARDS
            )
        ctx.increment_records(written)
        ctx.log.info("analyst_boards_stored", as_of=str(day), source=source, players=len(boards.players),
                     rows=written, model=boards.model)
