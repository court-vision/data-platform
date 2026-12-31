"""
Runs that were cut off (services/facts/cut_runs.py). During a deploy two containers are up, and only the pipeline's
lock tells a run the old one is still on from one that died. `rival` is that other container's session.
"""

import time
from datetime import datetime, timedelta

import psycopg2
import pytest
from freezegun import freeze_time

from core.locks import NAMESPACE, held, lock_key
from core.settings import settings
from cv_core.db.models.pipeline_run import PipelineRun
from services.facts import cut_runs
from services.facts.cut_runs import CUT_OFF, close_cut_runs
from tests.integration.test_morning_flow import et, morning  # noqa: F401 - a fixture

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def no_runs(integration_db):
    PipelineRun.delete().execute()
    yield
    PipelineRun.delete().execute()


@pytest.fixture
def rival(integration_db):
    """The other container: `rival("name")` has it take that pipeline's lock, `rival.close()` kills it."""
    conn = psycopg2.connect(settings.database_url)
    conn.autocommit = True

    def hold(name):
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s, %s)", (NAMESPACE, lock_key(name)))
            assert cur.fetchone()[0]

    hold.close = conn.close
    yield hold
    conn.close()


def _run(name, minutes_ago=0, status="running"):
    return PipelineRun.create(pipeline_name=name, status=status,
                              started_at=datetime.utcnow() - timedelta(minutes=minutes_ago))


def _status(run):
    return PipelineRun.get_by_id(run.id).status


def test_held_names_the_pipelines_another_session_is_on(rival):
    names = ["game_plays", "news_feed", "analyst"]
    assert held(names) == set()
    rival("game_plays")
    rival("something_else")
    assert held(names) == {"game_plays"}


def test_a_run_nobody_is_on_was_cut_off():
    cut, done = _run("game_plays"), _run("news_feed", status="success")
    assert close_cut_runs() == 1
    row = PipelineRun.get_by_id(cut.id)
    assert (row.status, row.error_message) == ("failed", CUT_OFF) and row.completed_at is not None
    assert _status(done) == "success"
    assert close_cut_runs() == 0


def test_the_old_containers_run_is_left_until_it_dies(rival):
    rival("game_plays")
    alive, dead = _run("game_plays"), _run("news_feed")
    assert close_cut_runs() == 1
    assert (_status(alive), _status(dead)) == ("running", "failed")
    assert PipelineRun.is_running("game_plays")

    rival.close()
    gives_up = time.monotonic() + 5     # the server lets go of the lock a moment after the session ends
    while not close_cut_runs() and time.monotonic() < gives_up:
        time.sleep(0.02)
    assert _status(alive) == "failed"


def test_only_the_newest_run_of_a_held_pipeline_is_alive(rival):
    rival("game_plays")
    orphan, alive = _run("game_plays", minutes_ago=50), _run("game_plays")
    assert close_cut_runs() == 1
    assert (_status(orphan), _status(alive)) == ("failed", "running")


def test_a_run_that_ends_while_it_is_looked_at_keeps_its_end(monkeypatch):
    run = _run("game_plays")

    def ends_meanwhile(names):
        run.mark_success(7)
        return set()

    monkeypatch.setattr(cut_runs, "held", ends_meanwhile)
    assert close_cut_runs() == 0
    assert _status(run) == "success"


def test_a_morning_runs_a_cut_analyst_again(morning):  # noqa: F811
    morning["cv"] = morning["espn"] = 1
    with freeze_time(et(4)):
        PipelineRun.start_run("model_score")
        PipelineRun.start_run("analyst")            # and the container that was on it is gone
    assert morning["run"](et(4, 5)).due_at == et(5)  # an hour after it began, as after any failed run
    morning["run"](et(5))
    assert morning["ran"] == ["analyst"]
