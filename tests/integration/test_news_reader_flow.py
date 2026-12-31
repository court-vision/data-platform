"""
The news reader as the flows service runs it (services/steps/news_reader_flow.py), against Postgres: when a look
runs it, when the next one is, and that a claim which moved a verdict brings the availability source's look.
"""

import asyncio
from datetime import date, datetime, timedelta, timezone

import pytest
from freezegun import freeze_time

from db.base import db
from cv_core.db.models.nba.availability import PlayerAvailability
from cv_core.db.models.nba.players import Player
from pipelines import news_claims
from schemas.common import ApiStatus
from schemas.flows import Look
from schemas.pipeline import PipelineResult
from services.steps import news_reader_flow

pytestmark = pytest.mark.integration

NOW = datetime(2026, 3, 3, 17, tzinfo=timezone.utc)
WEMBANYAMA = 1641705


@pytest.fixture
def reader(integration_db, monkeypatch):
    """The reader: `left` answers what each check finds left to do, in turn (None: something)."""
    class Reader:
        ran, left, read, status, writes = [], [None, "nothing_unread"], 2, ApiStatus.SUCCESS, None

    async def run_pipeline(name, nba_date=None):
        Reader.ran.append(name)
        if Reader.writes:
            Reader.writes()
        if isinstance(Reader.status, Exception):
            raise Reader.status
        return PipelineResult(status=Reader.status, message="", started_at="", records_processed=Reader.read)

    Reader.ran = []
    monkeypatch.setattr(news_reader_flow, "run_pipeline", run_pipeline)
    monkeypatch.setattr(news_reader_flow, "idle_reason", lambda now=None: Reader.left.pop(0))
    news_claims.release()
    yield Reader
    news_claims.release()


def _look():
    with freeze_time(NOW):
        return asyncio.run(news_reader_flow.look(Look()))


def test_a_run_that_left_nothing_has_no_next_look(reader):
    answer = _look()
    assert reader.ran == ["news_claims"] and answer.did == "news_claims: success, 2 read"
    assert (answer.due_at, answer.timed) == (None, [])


def test_with_nothing_to_ask_nothing_runs(reader):
    reader.left = ["month_cap_reached"]
    answer = _look()
    assert reader.ran == [] and answer.did == "nothing to ask (month_cap_reached)" and answer.due_at is None


@pytest.mark.parametrize(("status", "read", "minutes"), [
    (ApiStatus.SUCCESS, 4, 5),                    # its cap or its time budget
    (ApiStatus.SUCCESS, 0, 30),                   # an item it can't ask about
    (ApiStatus.ERROR, 0, 30),
    (RuntimeError("no"), 0, 30),
    (ApiStatus.SKIPPED, 0, 2),                    # somebody's own run has the lock
])
def test_work_that_is_left_sets_the_next_look(reader, status, read, minutes):
    reader.left, reader.status, reader.read = [None, None], status, read
    assert _look().due_at == NOW + timedelta(minutes=minutes)


def test_a_refusal_of_the_account_holds_it_off(reader):
    until = news_claims.hold("http_402", NOW)
    reader.left = ["held_after_http_402"]
    assert _look().due_at == until and reader.ran == []
    reader.left = [None, "held_after_http_402"]
    assert _look().due_at == until


def test_a_claim_that_moved_a_verdict_brings_the_availability_sources_look(reader):
    Player.create(id=WEMBANYAMA, name="Victor Wembanyama", name_normalized="victor wembanyama", espn_id=5104157)

    def claim():
        (at,) = db.execute_sql("SELECT clock_timestamp()").fetchone()
        PlayerAvailability.create(player=WEMBANYAMA, game_date=date(2026, 3, 3), verdict="out", changed_at=at,
                                  updated_at=at, moved_at=at, news_at=at)

    reader.writes = claim
    assert [(t.object, t.key, t.due_at) for t in _look().timed] == [("Source", "availability", NOW)]
    reader.writes, reader.left = None, [None, "nothing_unread"]
    assert _look().timed == []                    # what was there before the run isn't its doing
