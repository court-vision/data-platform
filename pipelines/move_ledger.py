"""
Move Ledger Pipeline — rebuilds the move ledger each night.

The move ledger (league.move_outcomes, the Dime autopilot plan's step 1) is every
add and drop each team in a league made, read off the day-to-day differences in
league.lineup_snapshots, who made each (Court Vision's own writes), and what it
earned afterwards in the box scores, scored with the league's own scoring.

Since the Rust plan's step 3b the rebuild runs here (services/facts/ledger_rebuild.py):
this pipeline reads each league's stored days, writes and box scores, and the
features service scores the moves (POST /v1/ledger/score). The backend's own
rebuild, the fallback until the plan's step 7, is gone: with the features
service not configured (FEATURES_SERVER_ENDPOINT and FEATURES_TOKEN) the run
fails, and the first league it did not answer for (unreachable, an error status,
a refusal) stops and fails the run, since the rest would wait out the same
failure; an answer that is not the league's moves scored fails that league
alone. Each league's rows are replaced whole, so a rerun (a forced Run, the next
poll) is always safe, and the first run back-fills the season from opening
night.

Timing: POST_GAME after `lineup_snapshots` (the night's rosters) and
`player_game_stats` (the night's box scores); an unmet dependency is a silent
per-poll skip, so a WITHHOLD night that holds the snapshots back holds this
back too.

Counters: a league rebuilt is a processed record; a league that could not be
rebuilt (a read, the features service, the write) is a failed record with its
error; a features service that is not configured is one failed record. Any
failure then fails the run: the post-game batch skips a pipeline that already
succeeded that night, so only a failed run is retried by the next poll (which
rebuilds every league again, safely).
"""

from cv_core.logging import get_correlation_id
from cv_core.nba_calendar import fantasy_day
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from services.facts import ledger_rebuild


class MoveLedgerFailed(RuntimeError):
    """The night's rebuild did not finish: the run is recorded as failed, so it is retried."""


class MoveLedgerPipeline(BasePipeline):
    """Rebuilds every active league's move ledger, scored by the features service."""

    config = PipelineConfig(
        name="move_ledger",
        display_name="Move Ledger",
        description="Rebuilds each league's adds and drops and what they earned (scored by the features service)",
        target_table="league.move_outcomes",
        category=PipelineCategory.POST_GAME,
        trigger_slug="move-ledger",
        depends_on=("player_game_stats", "lineup_snapshots"),
        timeout_seconds=360,
    )

    def __init__(self):
        super().__init__()
        self.scorer = ledger_rebuild.ledger_scorer_from_settings()

    def execute(self, ctx: PipelineContext) -> None:
        if not self.scorer.enabled:
            ctx.increment_failed(1, "features_not_configured")
            ctx.log.warning("move_ledger_features_not_configured")
            raise MoveLedgerFailed("the features service is not configured (FEATURES_SERVER_ENDPOINT, FEATURES_TOKEN)")
        self._rebuild(ctx)

    def _rebuild(self, ctx: PipelineContext) -> None:
        """Every active league rebuilt here, one at a time. A league that fails (a read, the
        write, an answer that isn't its own) is a failed record and the others go on; the first
        league the features service did not answer for stops the run, since the rest would wait
        out the same failure, and the next poll rebuilds every league again."""
        keys = ledger_rebuild.active_leagues(fantasy_day())
        failed: list[str] = []
        for key in keys:
            try:
                result = ledger_rebuild.rebuild_league(key, self.scorer, correlation_id=get_correlation_id())
            except ledger_rebuild.LedgerScoringFailed as exc:
                ctx.increment_failed(1, f"features_failed:{exc.reason}")
                ctx.log.warning("move_ledger_league", league=key.provider_league_id, season=key.season, ok=False,
                                error=str(exc)[:300], scored_by="features")
                raise MoveLedgerFailed(
                    f"the features service could not score {key.provider_league_id}/{key.season} ({exc.reason})"
                ) from exc
            except Exception as exc:  # one league's failure must not stop the others
                failed.append(f"{key.provider_league_id}/{key.season}")
                ctx.increment_failed(1, f"league_failed:{type(exc).__name__}")
                ctx.log.warning("move_ledger_league", league=key.provider_league_id, season=key.season, ok=False,
                                error=f"{type(exc).__name__}: {str(exc)[:300]}")
                continue
            ctx.increment_records(1)
            ctx.log.info("move_ledger_league", league=key.provider_league_id, season=key.season, ok=True,
                         days=result.days, moves=result.moves, by_source=result.by_source, scored_by="features")
        if not keys:
            ctx.log.info("move_ledger_no_active_leagues")
        if failed:
            raise MoveLedgerFailed(f"{len(failed)} of {len(keys)} leagues not rebuilt: {', '.join(failed)}")
