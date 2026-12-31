"""
Live Projection Pipeline: every player's line for each game left, repriced
every morning (the Live rankings plan, step 2).

The preseason projection stops on Oct 31. Each morning of the regular season
this stores the live one (skill per minute, role by situation, games from the
return curves and the availability feed) in nba.player_projections under its
own source, `cv_live`: one row per player a day, his rest-of-season line when
he plays, the games he is expected to play from here (`projected_gp`, and
unrounded in `raw.games`), and in `raw` the timeline that prices any window of
days, his line per minute, and what each part read. `rates` is what he is
expected to do per minute over the rest of the season. `near.rates` is what he
does now, which counts whole on the row's own day and half as much every
`near.half_life_days` after it; a row priced on coefficients without near
rates has no `near`, and every game reads `rates`.

The numbers are the pricing engine's (the features service). This pipeline
decides when the morning may be built and writes it; it asks the engine for the
rows (services.clients.engine_client), and the engine reads the tables itself, as it
does for the state the desks are priced from. No other model stands behind it:
when the engine can't answer, the run fails and the next tick asks again.

The season's notes are read with it (a return date, or minutes and a share
of the offense, each with its own end), and a note saved in the
projections editor rebuilds the day's snapshot at once (`?rebuild`, below).
So are the analyst's own notes once it is live (`settings.analyst_live`, the
plan's step 5): the ones standing this morning, under the notes written by
hand. The analyst's run, which follows the day's boards, then stores the
snapshot again with what its reads wrote (`pipelines/analyst.py`).

The preseason snapshots (`cv`, `espn`) are untouched: rooms drafted before
opening night and their recaps still read them, and they are this model's
prior. The backend's in-season boards read the newest `cv_live` snapshot, and
fall back to the blend they used before when there is none.

It runs as the first link of the daily-rankings trigger, so the boards stored
that morning are built on it. One projection a day: a later tick keeps the
morning's, and only a forced run (`?force=true`, the dashboard's Run button)
rebuilds it. Like the boards it waits for last night: until every game of the
last game day has box scores, and the batch that writes them is done and
wrote nothing while they were being read, it raises `DataNotReady`, and from
`WAIT_UNTIL_HOUR_ET` it projects from what there is. And like the boards it stores nothing between midnight and
`DAY_TURNS_HOUR_ET`: the night's games are still coming in, and a projection
built then would be the one the morning keeps.

A note's rebuild (`rebuild` in the options, from the projections editor)
replaces the day's snapshot like a forced run but keeps the wait. A snapshot
already stored passed that wait, or was built once the morning stopped
waiting, so it is rebuilt on what there is now. With none stored yet and last
night's box scores still coming, nothing is stored: the morning's own run
would keep a snapshot short of last night's games all day, and it reads the
note anyway when it builds.

Before it asks for the build, the morning has the engine refit the chance
behind each injury status once a day (services/facts/status_refit.py, pricing engine
step 8b) and stores the table, adopted or not; the engine reads the newest
adopted one. A refit that fails is logged and the table in use stays.

The engine reads the box scores a moment after this run checked them. So the
check that the batch which writes them is whole is made again once the engine
has answered: a batch that started or ended in between may have left the
engine rows of both nights, and the morning waits as it would have.

Everything is written in one transaction: a reader resolving "the latest
snapshot" never finds half of one. The engine also hands back everything it
built the rows from, and that is stored with them (nba.morning_inputs): most of
it is overwritten as the season goes on, and with it the engine's replay builds
any morning again, exactly as it was or as an idea would have had it.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Optional
from uuid import UUID

from cv_core.logging import get_correlation_id
from core.settings import settings
from db.base import db
from cv_core.db.models.nba import Game, PlayerGameStats, PlayerProjection
from db.models.nba import MorningInputs
from pipelines.base import BasePipeline, DataNotReady
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.daily_rankings import (
    WAIT_UNTIL_HOUR_ET,
    batch_mark,
    batch_unsettled,
    last_game_day,
    now_eastern,
    today_et,
)
from services.facts.readiness import REGULAR_SEASON_PREFIX
from services.clients.engine_client import ANALYST, HAND, BuiltMorning, engine_client_from_settings, stored_rows

if TYPE_CHECKING:
    from typestry import features

SOURCE = "cv_live"
BATCH_SIZE = 500

# The batch that writes the box scores this reads
BOX_SCORES_PIPELINE = "player_game_stats"
# The other writer of box scores: the live-stats run (pipelines/live_game_stats.py), at each final
LIVE_STATS_PIPELINE = "live_game_stats"
# The fantasy day (ESPN's, and the backend's boards') turns at this hour, ET
DAY_TURNS_HOUR_ET = 3


def stored_on(season: str, day: date, source: str = SOURCE) -> int:
    """How many players the day's live snapshot holds."""
    return (
        PlayerProjection.select()
        .where((PlayerProjection.season == season) & (PlayerProjection.source == source)
               & (PlayerProjection.as_of_date == day))
        .count()
    )


def season_is_on(season: str, day: date) -> bool:
    """Whether there is a morning to project: a regular-season box score by `day`, and a game from it on."""
    return bool(
        PlayerGameStats.select()
        .where((PlayerGameStats.season == season) & (PlayerGameStats.season_type == "regular")
               & (PlayerGameStats.game_date <= day))
        .exists()
        and Game.select()
        .where((Game.season == season) & (Game.game_date >= day) & Game.game_id.startswith(REGULAR_SEASON_PREFIX))
        .exists()
    )


GAMES_MISSING_SQL = """
    SELECT g.game_id FROM nba.games g
    WHERE g.season = %s AND g.game_date = %s AND g.game_id LIKE %s AND NOT EXISTS (
        SELECT 1 FROM nba.player_game_stats s LEFT JOIN nba.pipeline_runs r ON r.id = s.pipeline_run_id
        WHERE s.game_id = g.game_id AND r.pipeline_name IS DISTINCT FROM %s)
    ORDER BY g.game_id
"""


def games_missing(season: str, last_night: Optional[date]) -> list[str]:
    """Regular-season games of the last game day that have no box score yet from the night's
    batch. The lines the live-stats run writes at each final do not count: the batch replaces them
    with the NBA's game log, and what the morning builds on (the boards too) waits for that."""
    if last_night is None:
        return []
    asked = (season, last_night, f"{REGULAR_SEASON_PREFIX}%", LIVE_STATS_PIPELINE)
    return [game_id for (game_id,) in db.execute_sql(GAMES_MISSING_SQL, asked).fetchall()]


def waiting_on(
    missing: list[str],
    last_night: Optional[date],
    now_et: datetime,
    unsettled: Optional[str] = None,
) -> Optional[str]:
    """Why the projection should not be built yet, or None when it can be.

    It can once every game of the last game day has box scores and the batch
    that writes them is done (`unsettled` is why it is not), or once the
    morning has gone on long enough that waiting costs the day's projection.
    """
    if last_night is None or now_et.hour >= WAIT_UNTIL_HOUR_ET:
        return None
    if missing:
        return f"{len(missing)} of the games of {last_night.isoformat()} have no box score yet"
    return unsettled


class LiveProjectionFailed(RuntimeError):
    """The run could not finish: it is recorded as failed, so the next tick takes it up again."""


def store(rows: list[dict], season: str, day: date, source: str = SOURCE) -> None:
    """Publish one day's snapshot of `source`, replacing what the day held, in one
    transaction: a reader resolving "the latest snapshot" never finds half of one."""
    snapshot = (
        (PlayerProjection.season == season)
        & (PlayerProjection.source == source)
        & (PlayerProjection.as_of_date == day)
    )
    preserve = [getattr(PlayerProjection, key) for key in PlayerProjection.STAT_KEYS] + [
        PlayerProjection.projected_gp, PlayerProjection.raw, PlayerProjection.pipeline_run_id,
    ]
    with db.atomic():
        stale = PlayerProjection.delete().where(snapshot)
        if rows:
            stale = stale.where(PlayerProjection.player.not_in([row["player"] for row in rows]))
        stale.execute()
        for i in range(0, len(rows), BATCH_SIZE):
            (
                PlayerProjection.insert_many(rows[i : i + BATCH_SIZE])
                .on_conflict(
                    conflict_target=[
                        PlayerProjection.player, PlayerProjection.season,
                        PlayerProjection.source, PlayerProjection.as_of_date,
                    ],
                    preserve=preserve,
                )
                .execute()
            )


def publish(built: BuiltMorning, kind: features.NotesRead, season: str, day: date,
            run_id: Optional[UUID]) -> list[dict]:
    """Store the morning everybody reads, `kind`'s build of it, with everything the engine built
    it from (nba.morning_inputs), in one transaction: built again from those inputs on the same
    coefficients, it is these rows. Returns them."""
    rows = stored_rows(built.builds[kind], SOURCE, run_id)
    if not built.inputs:
        raise ValueError("a morning is published with what it was built from: ask for its inputs")
    with db.atomic():
        store(rows, season, day)
        (
            MorningInputs.insert(season=season, as_of_date=day, notes=kind, inputs=built.inputs,
                                 pipeline_run_id=run_id)
            .on_conflict(
                conflict_target=[MorningInputs.season, MorningInputs.as_of_date],
                preserve=[MorningInputs.notes, MorningInputs.inputs, MorningInputs.pipeline_run_id,
                          MorningInputs.created_at],
            )
            .execute()
        )
    return rows


class LiveProjectionPipeline(BasePipeline):
    """Build and publish the morning's live projection."""

    config = PipelineConfig(
        name="live_projection",
        display_name="Live Projection",
        description="Every player's line for each game left, repriced each morning (skill, role, games)",
        target_table="nba.player_projections",
        category=PipelineCategory.SCHEDULED,
        plan="morning",
        reprices=True,
        trigger_slug="live-projection",
        cron_job="daily-rankings",      # first link of the chain: this, then the day's boards
        timeout_seconds=180,
        force_on_run=True,
    )

    def __init__(self):
        super().__init__()
        self.engine = engine_client_from_settings()

    def execute(self, ctx: PipelineContext) -> None:
        force = bool((ctx.options or {}).get("force"))
        rebuild = bool((ctx.options or {}).get("rebuild"))   # a note was saved: replace, but keep the wait
        season = settings.nba_season
        day = today_et()
        now_et = now_eastern()
        if now_et.hour < DAY_TURNS_HOUR_ET:
            ctx.increment_skipped(1, "day_over")
            ctx.log.warning("live_projection_day_over", today=str(day), hour_et=now_et.hour, forced=force)
            return

        held = stored_on(season, day)
        if held and not (force or rebuild):
            ctx.log.info("live_projection_kept", as_of=str(day), rows=held)
            return

        # Before the read, so a box-score batch that writes under it shows afterwards
        box_scores = batch_mark(BOX_SCORES_PIPELINE)
        if not season_is_on(season, day):
            ctx.log.info("live_projection_out_of_season", as_of=str(day))
            return

        last_night = last_game_day(day, season)
        waits = not force and not held      # a forced run, or one replacing a stored day, builds on what there is
        reason = waiting_on(
            games_missing(season, last_night), last_night, now_et,
            batch_unsettled(BOX_SCORES_PIPELINE, "box-score", box_scores),
        )
        if reason and waits:
            return self._not_ready(ctx, day, reason, rebuild)

        # the day's refit of the chance behind each status, before the engine reads the table
        self._refit(ctx, day)

        kind = ANALYST if settings.analyst_live else HAND
        built = self.engine.morning(season, day, [kind], correlation_id=get_correlation_id(), inputs=True)
        if not built.available or built.read is None:
            ctx.increment_failed(1, f"engine:{built.reason}")
            raise LiveProjectionFailed(f"the engine could not build the morning ({built.reason})")
        # Never empty: a morning with box scores and games left always projects someone, and the
        # client hands on no build without rows (it would replace the day's snapshot with nothing)
        build, read = built.builds[kind], built.read
        # The engine read after this run did: the batch must not have written under its read either
        moved = waiting_on([], last_night, now_et, batch_unsettled(BOX_SCORES_PIPELINE, "box-score", box_scores))
        if moved and waits:
            return self._not_ready(ctx, day, moved, rebuild)

        if read["prior"] is None:
            ctx.log.warning("live_projection_no_prior", season=season)
        rows = publish(built, kind, season, day, ctx.run_id)
        ctx.log.info(
            "live_projection_built",
            as_of=str(day), players=len(rows), lines=read["lines"], projected=read["projected"],
            prior=read["prior"], known_absences=build["known_absences"], newest_line=str(read["newest_line"]),
            coefficients=built.coefficients, version=built.version,
            notes=build["notes"], notes_in_force=build["notes_in_force"],
            analyst_notes=build["analyst_notes"], status_table=read["status_table"], statuses=read["statuses"],
        )

        ctx.increment_records(len(rows))

    def _not_ready(self, ctx: PipelineContext, day: date, reason: str, rebuild: bool) -> None:
        """Stop before anything is stored: the morning's run waits (`DataNotReady`), and a
        note's rebuild leaves the day to that run, which reads the note when it builds."""
        if rebuild:
            ctx.increment_skipped(1, "not_ready")
            ctx.log.info("live_projection_rebuild_waiting", as_of=str(day), reason=reason)
            return
        raise DataNotReady(reason)

    def _refit(self, ctx: PipelineContext, day: date) -> None:
        """The day's status refit (`refit_once`). One that fails leaves the table in use, and the build goes on."""
        # here, not at the top: the refit reads the availability pipeline's replay, which imports
        # the pipeline registry this module is part of
        from services.facts.status_refit import refit_once

        try:
            refitted = refit_once(day, datetime.now(timezone.utc), self.engine, ctx.run_id)
        except Exception as exc:
            ctx.log.warning("status_refit_failed", as_of=str(day), error=f"{type(exc).__name__}: {exc}")
            return
        if refitted is not None:
            table, fit = refitted
            ctx.log.info(
                "status_refit", as_of=str(day), id=table, adopted=fit["adopted"], test_players=fit["test_players"],
                brier_fixed=fit["brier_fixed"], brier_fitted=fit["brier_fitted"], chances=fit["chances"],
            )
