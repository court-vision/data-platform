"""A run asked for by hand with a date: what only says how things stand now isn't stored under an old one."""

import asyncio
from datetime import date, datetime, timedelta, timezone

import pytest

import pipelines
from api.v1 import pipelines as routes
from cv_core.nba_calendar import EASTERN
from pipelines import PIPELINE_REGISTRY
from schemas.common import ApiStatus
from schemas.pipeline import PipelineResult
from services.clients import flows_client
from services.facts import nights

pytestmark = pytest.mark.unit

ONLY_NOW = sorted(name for name, cls in PIPELINE_REGISTRY.items() if cls.config.only_now)


@pytest.fixture
def run(monkeypatch):
    """Ask for a run with a date. `run.ran` has what began, `run.first` when the next day's first game does."""
    async def in_a_thread(fn, *args):
        return fn(*args)

    def ask(name: str, day: date | None) -> ApiStatus:
        async def began(self, date_override=None, **_):
            ask.ran.append((name, date_override))
            return PipelineResult(status=ApiStatus.SUCCESS, message="stored", started_at="")

        monkeypatch.setattr(PIPELINE_REGISTRY[name], "run", began)
        ask.said = asyncio.run(pipelines.run_pipeline(name, date_override=day))
        return ApiStatus(ask.said.status)

    ask.ran, ask.first = [], None
    monkeypatch.setattr(pipelines, "run_in_db_thread", in_a_thread)
    monkeypatch.setattr(nights, "first_start", lambda day: ask.first)
    return ask


def today() -> date:
    return datetime.now(EASTERN).date()


@pytest.mark.parametrize("name", ONLY_NOW)
def test_an_old_date_stores_nothing(run, name):
    old = today() - timedelta(days=2)
    assert run(name, old) == ApiStatus.SKIPPED and run.ran == []
    assert str(old) in run.said.message


def test_last_nights_date_is_taken_until_the_next_games_begin(run):
    last_night, minute = today() - timedelta(days=1), timedelta(minutes=1)
    run.first = datetime.now(timezone.utc) + minute
    assert run("team_stats", last_night) == ApiStatus.SUCCESS
    run.first = datetime.now(timezone.utc) - minute     # tonight's games are in the totals from here on
    assert run("team_stats", last_night) == ApiStatus.SKIPPED
    assert run.ran == [("team_stats", last_night)]


def test_a_run_without_a_date_and_a_source_that_keeps_its_past_go_ahead(run):
    assert run("player_ownership", None) == ApiStatus.SUCCESS
    assert run("player_game_stats", date(2025, 11, 3)) == ApiStatus.SUCCESS
    assert len(run.ran) == 2


def test_what_a_backfill_leaves_out_isnt_a_failure_of_it(run, monkeypatch):
    """The run of everything for an old date, waited for: every pipeline it can run went well."""
    async def in_a_thread(fn, *args):
        return fn(*args)

    async def poke(why):
        return True

    async def all_of(date_override, names):
        return {name: PipelineResult(status=ApiStatus.SUCCESS, message="stored", started_at="") for name in names}

    monkeypatch.setattr(routes, "run_in_db_thread", in_a_thread)
    monkeypatch.setattr(routes, "run_all_pipelines", all_of)
    monkeypatch.setattr(flows_client, "poke_engine", poke)
    answer = asyncio.run(routes.trigger_all_pipelines_sync("", today() - timedelta(days=2)))
    assert answer.status == ApiStatus.SUCCESS
    assert not set(answer.data) & set(ONLY_NOW) and all(name in answer.message for name in ONLY_NOW)
