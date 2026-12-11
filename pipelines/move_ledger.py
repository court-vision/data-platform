"""
Move Ledger Pipeline — rebuilds the move ledger each night.

The move ledger (usr.move_outcomes, the Dime autopilot plan's step 1) is every
add and drop each team in a league made, read off the day-to-day differences in
usr.lineup_snapshots, who made each (Court Vision's own writes), and what it
earned afterwards in the box scores, scored with the league's own scoring.

Since the Rust plan's step 3b the rebuild runs here (services/ledger_rebuild.py):
this pipeline reads each league's stored days, writes and box scores, and the
features service scores the moves (POST /v1/ledger/score). It asks the backend
to rebuild as before (POST /v1/internal/jobs/ledger/run) when the features
service is not configured (FEATURES_SERVER_ENDPOINT and FEATURES_TOKEN), and
when it could not score a league (unreachable, an error status, a refusal: the
boards' rule): the rest of that run is the backend's, which rebuilds every
league again. The backend's copy goes at step 7. Each league's rows are replaced whole, so a
rerun (a forced Run, the next poll) is always safe, and the first run
back-fills the season from opening night.

Timing: POST_GAME after `lineup_snapshots` (the night's rosters) and
`player_game_stats` (the night's box scores); an unmet dependency is a silent
per-poll skip, so a WITHHOLD night that holds the snapshots back holds this
back too.

Counters: a league rebuilt is a processed record; a league that could not be
rebuilt (a read, the features service, the write) is a failed record with its
error; a backend that could not be asked is one failed record. Either failure
then fails the run: the post-game batch skips a pipeline that already
succeeded that night, so only a failed run is retried by the next poll (which
rebuilds every league again, safely).
"""

from core.logging import get_correlation_id
from core.nba_calendar import fantasy_day
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from services import ledger_rebuild
from services.backend_client import backend_client_from_settings


class MoveLedgerFailed(RuntimeError):
    """The night's rebuild did not finish: the run is recorded as failed, so it is retried."""


class MoveLedgerPipeline(BasePipeline):
    """Rebuilds every active league's move ledger, scored by the features service."""

    config = PipelineConfig(
        name="move_ledger",
        display_name="Move Ledger",
        description="Rebuilds each league's adds and drops and what they earned (scored by the features service)",
        target_table="usr.move_outcomes",
        category=PipelineCategory.POST_GAME,
        trigger_slug="move-ledger",
        depends_on=("player_game_stats", "lineup_snapshots"),
        timeout_seconds=360,
    )

    def __init__(self):
        super().__init__()
        self.backend_client = backend_client_from_settings()
        self.scorer = ledger_rebuild.ledger_scorer_from_settings()

    def execute(self, ctx: PipelineContext) -> None:
        if self.scorer.enabled:
            unscored = self._rebuild(ctx)
            if unscored is None:
                return
            ctx.log.warning("move_ledger_features_failed", reason=unscored, fallback="backend")
        self._relay(ctx)

    def _relay(self, ctx: PipelineContext) -> None:
        """The backend rebuilds every active league (its copy, until step 7)."""
        run = self.backend_client.run_ledger(correlation_id=get_correlation_id())
        if not run.ok:
            ctx.increment_failed(1, run.reason or "backend_unavailable")
            ctx.log.warning("move_ledger_backend_unavailable", reason=run.reason, error=run.error)
            raise MoveLedgerFailed(f"the backend could not be asked ({run.reason or 'backend_unavailable'})")
        failed: list[str] = []
        for league in run.leagues:
            if league.ok:
                ctx.increment_records(1)
            else:
                failed.append(f"{league.provider_league_id}/{league.season}")
                ctx.increment_failed(1, f"league_failed:{league.error or 'unknown'}")
            ctx.log.info(
                "move_ledger_league",
                league=league.provider_league_id,
                season=league.season,
                ok=league.ok,
                days=league.days,
                moves=league.moves,
                by_source=league.by_source,
                error=league.error,
            )
        if not run.leagues:
            ctx.log.info("move_ledger_no_active_leagues")
        if failed:
            raise MoveLedgerFailed(f"{len(failed)} of {len(run.leagues)} leagues not rebuilt: {', '.join(failed)}")

    def _rebuild(self, ctx: PipelineContext) -> str | None:
        """Every active league rebuilt here, one at a time; a league that fails (a read, the
        write) is a failed record. The first league the features service could not score stops
        it and returns why, before anything is counted, so the backend answers the run."""
        keys = ledger_rebuild.active_leagues(fantasy_day())
        done: list = []
        for key in keys:
            try:
                done.append((key, ledger_rebuild.rebuild_league(key, self.scorer, correlation_id=get_correlation_id())))
            except ledger_rebuild.LedgerScoringFailed as exc:
                ctx.log.warning("move_ledger_league", league=key.provider_league_id, season=key.season, ok=False,
                                error=str(exc)[:300], scored_by="features")
                return exc.reason
            except Exception as exc:  # one league's failure must not stop the others
                done.append((key, exc))
        failed: list[str] = []
        for key, result in done:
            if isinstance(result, Exception):
                failed.append(f"{key.provider_league_id}/{key.season}")
                ctx.increment_failed(1, f"league_failed:{type(result).__name__}")
                ctx.log.warning("move_ledger_league", league=key.provider_league_id, season=key.season, ok=False,
                                error=f"{type(result).__name__}: {str(result)[:300]}")
                continue
            ctx.increment_records(1)
            ctx.log.info("move_ledger_league", league=key.provider_league_id, season=key.season, ok=True,
                         days=result.days, moves=result.moves, by_source=result.by_source, scored_by="features")
        if not keys:
            ctx.log.info("move_ledger_no_active_leagues")
        if failed:
            raise MoveLedgerFailed(f"{len(failed)} of {len(keys)} leagues not rebuilt: {', '.join(failed)}")
        return None
