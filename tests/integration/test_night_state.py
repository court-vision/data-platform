"""
Where a game night stands (services/steps/night_state.py), against Postgres: which writes to the game log move it.
"""

from datetime import date, datetime, timedelta, timezone

import pytest

from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.players import Player
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines.live_game_stats import LIVE_STATS_PIPELINE
from services.steps.night_state import night_state

pytestmark = pytest.mark.integration

NIGHT = date(2026, 3, 4)
AT = datetime(2026, 3, 5, 1, 0)


@pytest.fixture
def line(integration_db):
    """Writes a player's line of a night, as a run of `pipeline` left it."""
    def clear():
        for model in (PlayerGameStats, PipelineRun, Player):
            model.delete().execute()

    clear()

    def write(player_id: int, pipeline: str, at: datetime, night: date = NIGHT) -> None:
        Player.get_or_create(id=player_id, defaults={"name": f"P{player_id}", "name_normalized": f"p{player_id}"})
        PlayerGameStats.insert(
            player_id=player_id, team_id="GSW", game_date=night, fpts=1, pts=1, reb=0, ast=0, stl=0, blk=0, tov=0, min=5,
            fgm=0, fga=0, fg3m=0, fg3a=0, ftm=1, fta=1, pipeline_run_id=PipelineRun.start_run(pipeline).id, updated_at=at,
        ).execute()

    yield write
    clear()


def test_a_night_nothing_is_stored_of(line):
    state = night_state(NIGHT, final=False)
    assert (state.night, state.final, state.lines_at) == (NIGHT, False, None)


def test_the_newest_line_live_stats_wrote_of_the_night(line):
    line(1, LIVE_STATS_PIPELINE, AT)
    line(2, LIVE_STATS_PIPELINE, AT + timedelta(minutes=40))
    line(3, LIVE_STATS_PIPELINE, AT + timedelta(hours=30), night=date(2026, 3, 5))
    state = night_state(NIGHT, final=True)
    assert state.final and state.lines_at == (AT + timedelta(minutes=40)).replace(tzinfo=timezone.utc)


def test_the_nights_batch_does_not_move_it(line):
    line(1, LIVE_STATS_PIPELINE, AT)
    line(2, "player_game_stats", AT + timedelta(hours=3))
    assert night_state(NIGHT, final=True).lines_at == AT.replace(tzinfo=timezone.utc)
