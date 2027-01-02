"""
POST /v1/internal/pipelines/post-game: every post-game pipeline run by hand, for tonight or a backfill.
(A game night runs itself: tests/integration/test_night_flow.py.)

The database is faked at the model boundary: these are tests of what the endpoint starts and of the batch
runner behind it, not of Peewee.
"""

import asyncio
import os
from datetime import date, datetime, time

import pytest
from fastapi import FastAPI
from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient
from freezegun import freeze_time

from api.v1 import pipelines as pipelines_api
from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import PipelineBatch
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines import PIPELINE_REGISTRY, get_pipelines_by_category
from pipelines.config import PipelineCategory

PATH = "/v1/internal/pipelines/post-game"
NBA_DATE = date(2026, 3, 4)
NAMES = [cls.config.name for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)]

IN_WINDOW = "2026-03-05T06:00:00Z"  # 01:00 ET
# The night's last tip, 22:00 ET: what "ran tonight" is counted from.
TONIGHT_SINCE = datetime(2026, 3, 5, 3, 0)
# The run that covered the night before: 01:00 ET on the 4th, which is after
# midnight UTC of NBA_DATE.
LAST_NIGHT_UTC = datetime(2026, 3, 4, 6, 0)


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(pipelines_api.router, prefix="/v1/internal")
    # FastAPI builds an included route's dependant on first use. Under
    # freeze_time, datetime.date is freezegun's FakeDate, and pydantic cannot
    # build a schema for the real `date` query parameters. Build them now.
    list(iter_route_contexts(app.routes))
    return TestClient(app)


def _headers():
    return {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}


@pytest.fixture
def batches(monkeypatch):
    """The batch rows, captured instead of written; a night whose last tip is at 22:00 ET."""
    written = []

    async def same_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    def fake_open(cls, category, nba_date, decision, reason, pipelines=None,
                  job_id=None, forced=False, alerted=False):
        written.append({"category": category, "nba_date": nba_date, "decision": decision, "reason": reason,
                        "pipelines": pipelines or {}, "job_id": job_id, "forced": forced})
        return type("Row", (), {"id": len(written)})()

    monkeypatch.setattr(pipelines_api, "run_in_db_thread", same_thread)
    monkeypatch.setattr(PipelineBatch, "open", classmethod(fake_open))
    monkeypatch.setattr(Game, "get_latest_game_time_on_date", classmethod(lambda cls, d: time(22, 0)))
    return written


@pytest.fixture
def dispatched(monkeypatch):
    """The batches the endpoint starts, captured instead of run."""
    started: list[dict] = []

    def fake_background(job_id, **kwargs):
        started.append(kwargs | {"job_id": job_id})
        return asyncio.sleep(0)

    monkeypatch.setattr(pipelines_api, "_run_pipelines_background", fake_background)
    return started


async def _in_a_thread(fn, *args, **kwargs):
    """run_in_db_thread without the connection: the run-table reads here are faked."""
    return await asyncio.to_thread(fn, *args, **kwargs)


def _only_last_night_succeeded(monkeypatch):
    """Every pipeline's one successful run is last night's."""

    def was_successful(cls, name, nba_date, after=None, before=None):
        cutoff = after if after is not None else datetime.combine(nba_date, time.min)
        return LAST_NIGHT_UTC >= cutoff

    monkeypatch.setattr(
        PipelineRun, "was_successful_on_date", classmethod(was_successful)
    )


@pytest.mark.api
class TestWhatItStarts:
    def test_a_bare_post_starts_nothing(self, client, batches, dispatched):
        """gofer sent one for every look until the nights became flows: it must not start the whole batch."""
        with freeze_time(IN_WINDOW):
            res = client.post(PATH, headers=_headers(), json={"trigger": "event", "events": []})
        assert res.status_code == 422 and "force=true" in res.json()["detail"]
        assert batches == [] and dispatched == []

    def test_a_forced_run_is_tonights_and_goes_on_record(self, client, batches, dispatched):
        with freeze_time(IN_WINDOW):
            res = client.post(PATH, headers=_headers(), params={"force": "true"})

        [started] = dispatched
        assert started["job_id"] in res.json()["message"]
        assert started["pipeline_names"] == NAMES
        # Tonight's batch, not a backfill: the pipelines keep their own checks.
        assert (started["nba_date"], started["date_override"]) == (NBA_DATE, None)
        assert started["dependencies_since"] == TONIGHT_SINCE
        [row] = batches
        assert (row["nba_date"], row["decision"], row["forced"]) == (NBA_DATE, "dispatched", True)
        assert row["job_id"] == started["job_id"] and set(row["pipelines"]) == set(NAMES)
        assert started["batch_id"] == 1

    def test_a_backfill_goes_by_the_date_given(self, client, batches, dispatched):
        """It has no last tip to count from; its dependencies are judged by the date."""
        with freeze_time(IN_WINDOW):
            client.post(PATH, headers=_headers(), params={"date": "2026-03-01"})

        [started] = dispatched
        assert started["nba_date"] == started["date_override"] == date(2026, 3, 1)
        assert started["dependencies_since"] is None

    def test_a_backfill_leaves_out_what_can_only_be_read_now_and_says_so(self, client, batches, dispatched):
        """An old date would get today's numbers. Last night's is taken: nothing has changed since."""
        with freeze_time(IN_WINDOW):
            said = client.post(PATH, headers=_headers(), params={"date": "2026-03-01"}).json()["message"]
        left_out = [name for name in NAMES if PIPELINE_REGISTRY[name].config.only_now]
        [started] = dispatched
        assert started["pipeline_names"] == [name for name in NAMES if name not in left_out]
        assert len(left_out) == 5 and all(name in said for name in left_out)
        assert set(batches[0]["pipelines"]) == set(started["pipeline_names"])

    def test_a_forced_run_on_a_day_without_games_goes_by_the_date_too(
        self, client, batches, dispatched, monkeypatch
    ):
        monkeypatch.setattr(Game, "get_latest_game_time_on_date", classmethod(lambda cls, d: None))
        with freeze_time(IN_WINDOW):
            client.post(PATH, headers=_headers(), params={"force": "true"})
        assert dispatched[0]["dependencies_since"] is None


@pytest.mark.api
class TestDependenciesMeanTonight:
    """A post-game dependency is met by tonight's run, not last night's.

    The date-based cutoff is midnight UTC of the NBA date, and post-game runs
    start after midnight UTC, so last night's success sits inside tonight's
    cutoff. Through 2025-26 that let `player_season_stats` run at the first
    poll, before `player_game_stats` had the night's games: on 38 nights the
    season rows were written ahead of the game log, with the late games'
    players a game behind.
    """

    def test_last_nights_run_satisfies_the_date_cutoff_but_not_tonights(self, monkeypatch):
        _only_last_night_succeeded(monkeypatch)
        season_stats = PIPELINE_REGISTRY["player_season_stats"]

        with freeze_time(IN_WINDOW):
            loose = pipelines_api._check_unmet_dependencies(season_stats, set())
            tonight = pipelines_api._check_unmet_dependencies(
                season_stats, set(), since=TONIGHT_SINCE
            )

        assert loose == []  # the reading a backfill goes by
        assert tonight == ["player_game_stats"]

    def test_a_success_earlier_in_the_batch_still_counts(self, monkeypatch):
        _only_last_night_succeeded(monkeypatch)

        with freeze_time(IN_WINDOW):
            unmet = pipelines_api._check_unmet_dependencies(
                PIPELINE_REGISTRY["team_stats"],
                {"player_game_stats", "game_schedule"},
                since=TONIGHT_SINCE,
            )

        assert unmet == []

    def test_a_backfill_doesnt_wait_for_what_cant_be_run_for_its_date(self, monkeypatch):
        """lineup_snapshots can read a day that is gone by, and what it depends on can't."""
        monkeypatch.setattr(PipelineRun, "was_successful_on_date", classmethod(lambda cls, *a, **k: False))
        snapshots = PIPELINE_REGISTRY["lineup_snapshots"]
        with freeze_time(IN_WINDOW):
            assert pipelines_api._check_unmet_dependencies(snapshots, set(), date(2026, 3, 1)) == []
            assert pipelines_api._check_unmet_dependencies(snapshots, set()) == ["daily_matchup_scores"]
            # It was in the batch and didn't succeed, and its date went by in the meantime
            assert pipelines_api._check_unmet_dependencies(
                snapshots, set(), date(2026, 3, 1), batch=NAMES) == ["daily_matchup_scores"]
            assert pipelines_api._check_unmet_dependencies(
                PIPELINE_REGISTRY["player_rolling_stats"], set(), date(2026, 3, 1)) == ["player_game_stats"]

    def test_a_forced_rerun_of_tonights_batch_still_holds_the_dependents(
        self, client, batches, monkeypatch
    ):
        """`?force=true` skips the gates, not the dependency rule.

        The night an operator reaches for it is a night things are being held.
        On the date cutoff, a game log that failed in the forced batch left
        season, rolling and team stats running on last night's success, and
        that run then deduped them for the rest of the night.
        """
        from schemas.pipeline import PipelineResult

        run_batch = pipelines_api._run_pipelines_background
        dispatched = []

        def fake_background(job_id, **kwargs):
            dispatched.append(kwargs)
            return asyncio.sleep(0)

        _only_last_night_succeeded(monkeypatch)
        monkeypatch.setattr(pipelines_api, "_run_pipelines_background", fake_background)

        with freeze_time(IN_WINDOW):
            client.post(PATH, headers=_headers(), params={"force": "true"})

        assert len(dispatched) == 1
        assert dispatched[0]["dependencies_since"] == TONIGHT_SINCE
        # Tonight's batch, not a backfill: the pipelines keep their own checks.
        assert dispatched[0]["date_override"] is None

        # The batch as the endpoint dispatched it, with the game log not ready.
        ran: list[str] = []

        async def fake_run_pipeline(name, date_override=None, nba_date=None):
            ran.append(name)
            failed = name == "player_game_stats"
            return PipelineResult(
                status="error" if failed else "success",
                message=name,
                started_at="2026-03-05T06:00:00",
                error="Data not ready yet — will retry." if failed else None,
            )

        monkeypatch.setattr(pipelines_api, "run_pipeline", fake_run_pipeline)

        async def forced_batch() -> dict:
            manager = pipelines_api.get_job_manager()
            job = await manager.create_job(len(dispatched[0]["pipeline_names"]))
            await run_batch(job.job_id, **(dispatched[0] | {"batch_id": None, "after": None}))
            job = await manager.get_job(job.job_id)
            return {name: result.status for name, result in job.results.items()}

        with freeze_time(IN_WINDOW):
            statuses = asyncio.run(forced_batch())

        assert statuses["player_game_stats"] == "error"
        for name in ("player_season_stats", "player_rolling_stats", "team_stats"):
            assert statuses[name] == "skipped"
            assert name not in ran

    def test_dependents_wait_for_the_game_log_and_run_once_it_lands(self, monkeypatch):
        """Two batches of one night, through the real batch runner.

        First batch: the game log is not ready, so what depends on it is
        skipped rather than run against last night's success. Second batch: it
        lands, and they run behind it in the same batch.
        """
        from pipelines import PIPELINE_REGISTRY, get_pipelines_by_category
        from pipelines.config import PipelineCategory
        from schemas.pipeline import PipelineResult

        _only_last_night_succeeded(monkeypatch)
        monkeypatch.setattr(pipelines_api, "run_in_db_thread", _in_a_thread)
        names = [
            cls.config.name
            for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)
            if not cls.config.espn_gated
        ]
        ran: list[str] = []
        game_log_ready = {"value": False}

        async def fake_run_pipeline(name, date_override=None, nba_date=None):
            ran.append(name)
            failed = name == "player_game_stats" and not game_log_ready["value"]
            return PipelineResult(
                status="error" if failed else "success",
                message=name,
                started_at="2026-03-05T06:00:00",
                error="Data not ready yet — will retry." if failed else None,
            )

        monkeypatch.setattr(pipelines_api, "run_pipeline", fake_run_pipeline)

        async def batch() -> dict:
            manager = pipelines_api.get_job_manager()
            job = await manager.create_job(len(names))
            await pipelines_api._run_pipelines_background(
                job.job_id,
                pipeline_names=names,
                nba_date=NBA_DATE,
                dependencies_since=TONIGHT_SINCE,
            )
            job = await manager.get_job(job.job_id)
            return {name: result.status for name, result in job.results.items()}

        waits_on_game_log = {
            name for name in names
            if "player_game_stats" in PIPELINE_REGISTRY[name].config.depends_on
        }
        assert waits_on_game_log >= {"player_season_stats", "player_rolling_stats", "team_stats"}
        # lineup_snapshots waits for the ESPN-gated daily_matchup_scores instead,
        # which this batch never runs, and move_ledger waits for lineup_snapshots:
        # both stay skipped both times.
        def waits_on_gate(name: str) -> bool:
            return any(PIPELINE_REGISTRY[dep].config.espn_gated or waits_on_gate(dep)
                       for dep in PIPELINE_REGISTRY[name].config.depends_on)

        waits_on_espn_gate = {name for name in names if waits_on_gate(name)}
        assert waits_on_espn_gate == {"lineup_snapshots", "move_ledger"}

        with freeze_time(IN_WINDOW):
            first = asyncio.run(batch())

        assert first["player_game_stats"] == "error"
        assert all(first[name] == "skipped" for name in waits_on_game_log)
        assert not waits_on_game_log & set(ran)
        # What does not depend on it is not held up.
        assert first["game_schedule"] == "success"

        ran.clear()
        game_log_ready["value"] = True
        with freeze_time(IN_WINDOW):
            second = asyncio.run(batch())

        assert all(status == "success" for name, status in second.items() if name not in waits_on_espn_gate)
        assert all(second[name] == "skipped" for name in waits_on_espn_gate)
        assert not waits_on_espn_gate & set(ran)
        assert ran.index("game_schedule") < ran.index("team_stats")


@pytest.mark.api
class TestTheEndOfABatch:
    def test_the_end_runs_when_the_batch_record_cannot_be_closed(self, monkeypatch):
        """No connection for the batch's record (checked out before close runs): its end still runs."""
        from schemas.pipeline import PipelineResult

        async def fake_run_pipeline(name, date_override=None, nba_date=None):
            return PipelineResult(status="success", message=name, started_at="2026-03-05T06:00:00")

        async def no_connection(fn, *args, **kwargs):
            if fn == PipelineBatch.close:           # `is` never holds: each look at a class method makes a new one
                raise RuntimeError("connection pool exhausted")
            return fn(*args, **kwargs)

        ended = []

        async def after(succeeded):
            ended.append(set(succeeded))

        monkeypatch.setattr(pipelines_api, "run_pipeline", fake_run_pipeline)
        monkeypatch.setattr(pipelines_api, "run_in_db_thread", no_connection)
        monkeypatch.setattr(pipelines_api, "_check_unmet_dependencies", lambda *a, **k: [])

        async def batch():
            manager = pipelines_api.get_job_manager()
            job = await manager.create_job(1)
            await pipelines_api._run_pipelines_background(
                job.job_id, pipeline_names=["game_schedule"], nba_date=NBA_DATE, batch_id=1, after=after
            )

        asyncio.run(batch())
        assert ended == [{"game_schedule"}]

    @pytest.mark.parametrize(("succeeded", "pokes"), [
        ({"player_game_stats", "player_season_stats"}, 1),
        ({"game_schedule"}, 1),                                   # a game that moved is a price that moved
        ({"lineup_snapshots", "move_ledger"}, 0),
        (set(), 0),
    ])
    def test_it_pokes_the_engine_when_what_it_reads_was_stored(self, monkeypatch, succeeded, pokes):
        poked = []

        async def poke(why):
            poked.append(why)

        monkeypatch.setattr(pipelines_api, "poke_engine", poke)
        asyncio.run(pipelines_api._after_post_game(succeeded))
        assert poked == ["post-game was run by hand"] * pokes
