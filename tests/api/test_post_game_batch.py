"""
POST /v1/internal/pipelines/post-game: the durable batch record and the
end-of-night completeness sweep.

The failure this covers is the one from `docs/PENDING_PROD_CHECKS.md` #3: every
individual poll correctly decided there was nothing to do, nothing ever asked
whether the night as a whole had come up empty, and the evidence had to be
reconstructed afterwards from the shape of the data that was missing.

The database is faked at the model boundary — these are contract tests for the
endpoint's decisions, not for Peewee.
"""

import asyncio
import os
from datetime import date, datetime, time, timezone

import pytest
from fastapi import FastAPI
from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient
from freezegun import freeze_time

from api.v1 import pipelines as pipelines_api
from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import PipelineBatch
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines.gates import GateDecision
from services import espn_watermark, post_game

PATH = "/v1/internal/pipelines/post-game"
NBA_DATE = date(2026, 3, 4)

# Latest tip 22:00 ET -> window opens 00:30, closes 04:30 ET on the 5th (the 03:30 CST floor).
AFTER_WINDOW = "2026-03-05T10:00:00Z"   # 05:00 ET
BEFORE_WINDOW = "2026-03-05T04:00:00Z"  # 23:00 ET on the 4th
# The night's last tip, 22:00 ET: what "ran tonight" is counted from.
TONIGHT_SINCE = datetime(2026, 3, 5, 3, 0)
NEXT_NIGHT = date(2026, 3, 6)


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
    """Capture batch rows instead of writing them; expose the sweep latch."""

    class Written(list):
        """The batch rows, with the sweep latch hanging off them."""

        state = {"swept": False}

    written = Written()
    written.state = state = {"swept": False}

    async def same_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    def fake_open(cls, category, nba_date, decision, reason, pipelines=None,
                  job_id=None, forced=False, alerted=False):
        row = {
            "category": category, "nba_date": nba_date, "decision": decision,
            "reason": reason, "pipelines": pipelines or {}, "job_id": job_id,
            "forced": forced, "alerted": alerted,
        }
        written.append(row)
        return type("Row", (), {"id": len(written)})()

    monkeypatch.setattr(pipelines_api, "run_in_db_thread", same_thread)
    monkeypatch.setattr(PipelineBatch, "open", classmethod(fake_open))
    monkeypatch.setattr(
        PipelineBatch, "swept", classmethod(lambda cls, c, d: state["swept"])
    )
    monkeypatch.setattr(
        Game, "get_latest_game_time_on_date", classmethod(lambda cls, d: time(22, 0))
    )
    # The rest of what a look reads, answered as a quiet night: nothing running,
    # nothing failed, no ESPN to ask, games not final yet, the next night on the 6th.
    from pipelines.extractors.nba_api import NBAApiExtractor

    monkeypatch.setattr(PipelineRun, "is_running", classmethod(lambda cls, n, **kw: False))
    monkeypatch.setattr(PipelineRun, "count_since", classmethod(lambda cls, n, c: 0))
    monkeypatch.setattr(PipelineRun, "last_run_since", classmethod(lambda cls, n, c: None))
    monkeypatch.setattr(NBAApiExtractor, "check_all_games_final", lambda self, d: False)
    monkeypatch.setattr(pipelines_api, "probe_espn_watermark", lambda: None)
    monkeypatch.setattr(Game, "next_game_date_after", classmethod(lambda cls, d: NEXT_NIGHT))
    # A night whose looks have begun (a batch recorded): only the ones a test names.
    written.begun = begun = set()
    monkeypatch.setattr(PipelineBatch, "started", classmethod(lambda cls, c, d: d in begun))
    return written


async def _in_a_thread(fn, *args, **kwargs):
    """run_in_db_thread without the connection: the run-table reads here are faked."""
    return await asyncio.to_thread(fn, *args, **kwargs)


def _ran(monkeypatch, names: set[str]):
    """Only `names` have a successful run for the date."""
    monkeypatch.setattr(
        PipelineRun,
        "was_successful_on_date",
        classmethod(lambda cls, name, d, after=None, before=None: name in names),
    )


@pytest.mark.api
class TestCompletenessSweep:
    def test_a_night_where_nothing_ran_alerts_once(self, client, batches, alerts, monkeypatch):
        _ran(monkeypatch, set())

        with freeze_time(AFTER_WINDOW):
            res = client.post(PATH, headers=_headers())

        assert res.status_code == 200
        assert "never ran" in res.json()["message"]

        row = next(r for r in batches if r["decision"] == "window_closed")
        assert row["reason"] == "incomplete"
        assert row["nba_date"] == NBA_DATE
        assert row["alerted"] is True
        # Every post-game pipeline is named, not just a count.
        assert all(p["status"] == "never_ran" for p in row["pipelines"].values())

        assert alerts.keys() == [f"post_game_incomplete:{NBA_DATE}"]
        event = alerts.events[0]
        assert event.severity == "critical"
        assert "daily_matchup_scores" in event.fields["missing"]

    def test_a_complete_night_records_but_does_not_alert(self, client, batches, alerts, monkeypatch):
        from pipelines import get_pipelines_by_category
        from pipelines.config import PipelineCategory

        everything = {
            cls.config.name
            for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)
        }
        _ran(monkeypatch, everything)

        with freeze_time(AFTER_WINDOW):
            res = client.post(PATH, headers=_headers())

        assert "all pipelines ran" in res.json()["message"]
        row = next(r for r in batches if r["decision"] == "window_closed")
        assert row["reason"] == "complete" and row["alerted"] is False
        assert alerts.events == []

    def test_a_late_look_counts_only_the_nights_own_runs(self, client, batches, alerts, monkeypatch):
        """A night's due event delivered late (the next night has run by then) counts the
        runs between the night's last tip and the next game night's, not the next night's."""
        asked = []

        def was_successful(cls, name, d, after=None, before=None):
            asked.append((after, before))
            return False

        monkeypatch.setattr(PipelineRun, "was_successful_on_date", classmethod(was_successful))
        with freeze_time("2026-03-07T12:00:00Z"):   # after the 6th's games
            client.post(PATH, headers=_headers(), json=_due_look())

        # The next game night (the 6th) tips at 22:00 ET: 03:00Z on the 7th.
        assert asked and set(asked) == {(TONIGHT_SINCE, datetime(2026, 3, 7, 3, 0))}
        row = next(r for r in batches if r["decision"] == "window_closed")
        assert row["nba_date"] == NBA_DATE and row["reason"] == "incomplete"

    def test_the_close_records_the_game_logs_a_restart_lost(self, client, batches, alerts, bus, monkeypatch):
        """The batch that stored them died before its end: the night's close records them."""
        _ran(monkeypatch, _post_game_names())

        with freeze_time(AFTER_WINDOW):
            client.post(PATH, headers=_headers(), json=_due_look())

        assert bus.emitted("game_logs.stored") == [{"dates": ["2026-03-04"]}]
        # 05:00 ET on the 5th, past the 03:15 day turn: the morning's boards are due now.
        assert bus.due("daily_rankings.due") == [
            ({"dates": ["2026-03-05"]}, datetime(2026, 3, 5, 10, 0, tzinfo=timezone.utc))
        ]

    def test_the_close_records_nothing_already_on_the_bus(self, client, batches, alerts, bus, monkeypatch):
        bus.on_bus.append(("game_logs.stored", {"dates": ["2026-03-04"]}))
        _ran(monkeypatch, _post_game_names())

        with freeze_time(AFTER_WINDOW):
            client.post(PATH, headers=_headers(), json=_due_look())

        assert bus.emitted("game_logs.stored") == []
        assert bus.due("daily_rankings.due") == []

    def test_a_late_close_sets_no_old_mornings_boards_due(self, client, batches, alerts, bus, monkeypatch):
        _ran(monkeypatch, _post_game_names())

        with freeze_time("2026-03-07T12:00:00Z"):
            client.post(PATH, headers=_headers(), json=_due_look())

        assert bus.emitted("game_logs.stored") == [{"dates": ["2026-03-04"]}]
        assert bus.due("daily_rankings.due") == []

    def test_partial_night_names_only_what_is_missing(self, client, batches, alerts, monkeypatch):
        from pipelines import get_pipelines_by_category
        from pipelines.config import PipelineCategory

        everything = {
            cls.config.name
            for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)
        }
        _ran(monkeypatch, everything - {"daily_matchup_scores"})

        with freeze_time(AFTER_WINDOW):
            client.post(PATH, headers=_headers())

        row = next(r for r in batches if r["decision"] == "window_closed")
        assert row["pipelines"]["daily_matchup_scores"]["status"] == "never_ran"
        assert alerts.events[0].fields["missing"] == "daily_matchup_scores"
        assert alerts.events[0].fields["ran"] == len(everything) - 1

    def test_the_sweep_runs_once_per_night(self, client, batches, alerts, monkeypatch):
        """The endpoint keeps being polled for hours after the window closes.

        The latch is durable (a `window_closed` row) rather than in-memory,
        because the nightly deploy lands at 03:00 CST — inside the window this
        has to survive.
        """
        _ran(monkeypatch, set())

        with freeze_time(AFTER_WINDOW):
            client.post(PATH, headers=_headers())
            batches.state["swept"] = True   # the row the first poll wrote
            res = client.post(PATH, headers=_headers())

        assert "already swept" in res.json()["message"]
        assert len([r for r in batches if r["decision"] == "window_closed"]) == 1
        assert len(alerts.events) == 1

    def test_before_the_games_are_final_nothing_is_swept_or_recorded(
        self, client, batches, alerts, bus, monkeypatch
    ):
        """A look before the window opens (by hand: gofer only looks once the games are over).

        The scoreboard is not asked: before the night's games it can still show the
        night before, and a scoreboard on another date reads as final."""
        from pipelines.extractors.nba_api import NBAApiExtractor

        _ran(monkeypatch, set())
        asked = []
        monkeypatch.setattr(NBAApiExtractor, "check_all_games_final", lambda self, d: asked.append(d) or True)

        with freeze_time(BEFORE_WINDOW):
            res = client.post(PATH, headers=_headers())

        # 23:00 ET: the next look is the fallback, an hour after the window's estimated opening.
        assert res.json()["message"] == "Window not open yet for 2026-03-04; looks again at 01:30 ET"
        assert asked == []
        assert bus.due("post_game.due") == [
            ({"dates": ["2026-03-04"]}, datetime(2026, 3, 5, 6, 30, tzinfo=timezone.utc))
        ]
        assert batches == []
        assert alerts.events == []

    def test_no_games_means_no_sweep(self, client, batches, alerts, bus, monkeypatch):
        """An off day is not an incomplete night: nothing is due for it, and the next night is set."""
        monkeypatch.setattr(
            Game, "get_latest_game_time_on_date",
            classmethod(lambda cls, d: time(22, 0) if d == NEXT_NIGHT else None),
        )
        _ran(monkeypatch, set())

        with freeze_time(AFTER_WINDOW):
            res = client.post(PATH, headers=_headers())

        assert "No games scheduled" in res.json()["message"]
        assert batches == []
        assert alerts.events == []
        assert bus.cancelled("post_game.due") == [{"dates": ["2026-03-04"]}]
        assert [keys for keys, _ in bus.due("post_game.due")] == [{"dates": ["2026-03-06"]}]


@pytest.mark.api
class TestBatchRecords:
    def test_an_all_skipped_batch_is_recorded_with_per_pipeline_reasons(
        self, client, batches, alerts, monkeypatch
    ):
        """"Nothing to do" is a decision, and it is the one worth keeping."""
        from pipelines import get_pipelines_by_category
        from pipelines.config import PipelineCategory
        from pipelines.extractors.nba_api import NBAApiExtractor

        everything = {
            cls.config.name
            for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)
        }
        _ran(monkeypatch, everything)
        monkeypatch.setattr(PipelineRun, "is_running", classmethod(lambda cls, n, **kw: False))
        monkeypatch.setattr(PipelineRun, "count_since", classmethod(lambda cls, n, c: 1))
        monkeypatch.setattr(
            NBAApiExtractor, "check_all_games_final", lambda self, d: True
        )
        monkeypatch.setattr(pipelines_api, "probe_espn_watermark", lambda: None)
        monkeypatch.setattr(
            espn_watermark,
            "scoring_period_advanced",
            lambda nba_date, observed=None, succeeded_tonight=False, attempts_tonight=0: (
                GateDecision(False, "period_unchanged_already_ran", {"espn_period": 55})
            ),
        )
        # The night is ESPN's period 54: every team stored 55, so tonight's batch is in.
        monkeypatch.setattr(post_game, "night_period", lambda night: 54)

        # 02:15 CST: past daily_matchup_scores' earliest_run_time_cst of 02:00,
        # so the ESPN gate is what decides rather than the time gate, and a run
        # that stored the period past the night's settles it.
        with freeze_time("2026-03-05T08:15:00Z"):
            res = client.post(PATH, headers=_headers())

        assert "already completed" in res.json()["message"]
        row = next(r for r in batches if r["decision"] == "all_skipped")
        assert row["reason"] == "already_complete"
        assert row["pipelines"]["player_game_stats"]["reason"] == "already_ran"
        assert (
            row["pipelines"]["daily_matchup_scores"]["reason"]
            == "period_unchanged_already_ran"
        )


@pytest.mark.api
class TestTheProbeSamplesEveryLook:
    """`probe_espn_watermark` runs on every look at a night that has games.

    The measurement it exists for (`docs/PENDING_PROD_CHECKS.md` #4) is the
    interval between ESPN advancing `latestScoringPeriod` and its totals
    absorbing the day. With the 15-minute polls gone it samples the night's
    looks (the first after the games, the 02:00 CST gate, the ESPN waits
    around it), before any gate can return early, including the one that
    closes the night.
    """

    @pytest.fixture
    def probes(self, monkeypatch):
        calls = []
        monkeypatch.setattr(
            pipelines_api, "probe_espn_watermark", lambda: calls.append(1) or None
        )
        return calls

    def test_probes_before_the_window_opens(self, client, batches, probes, monkeypatch):
        _ran(monkeypatch, set())
        with freeze_time(BEFORE_WINDOW):
            client.post(PATH, headers=_headers())
        assert len(probes) == 1

    def test_probes_after_the_window_closes(self, client, batches, probes, monkeypatch):
        _ran(monkeypatch, set())
        with freeze_time(AFTER_WINDOW):
            client.post(PATH, headers=_headers())
        assert len(probes) == 1

    def test_does_not_probe_on_a_night_with_no_games(self, client, batches, probes, monkeypatch):
        monkeypatch.setattr(
            Game, "get_latest_game_time_on_date", classmethod(lambda cls, d: None)
        )
        _ran(monkeypatch, set())
        with freeze_time(AFTER_WINDOW):
            client.post(PATH, headers=_headers())
        assert probes == []


IN_WINDOW = "2026-03-05T06:00:00Z"  # 01:00 ET
# The run that covered the night before: 01:00 ET on the 4th, which is after
# midnight UTC of NBA_DATE.
LAST_NIGHT_UTC = datetime(2026, 3, 4, 6, 0)


def _only_last_night_succeeded(monkeypatch):
    """Every pipeline's one successful run is last night's."""

    def was_successful(cls, name, nba_date, after=None, before=None):
        cutoff = after if after is not None else datetime.combine(nba_date, time.min)
        return LAST_NIGHT_UTC >= cutoff

    monkeypatch.setattr(
        PipelineRun, "was_successful_on_date", classmethod(was_successful)
    )


def _slate_final(night: str = "2026-03-04") -> dict:
    """gofer's body for the slate.final event live stats records."""
    return {"trigger": "event", "events": [
        {"id": 7, "kind": "slate.final", "keys": {"dates": [night]}, "at": "2026-03-05T05:50:00Z"}]}


def _due_look(night: str = "2026-03-04") -> dict:
    """gofer's body for a night's post_game.due coming due."""
    return {"trigger": "event", "events": [
        {"id": 9, "kind": "post_game.due", "keys": {"dates": [night]}, "at": "2026-03-05T05:51:00Z",
         "due_at": "2026-03-05T08:00:00Z"}]}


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
        from pipelines import PIPELINE_REGISTRY

        _only_last_night_succeeded(monkeypatch)
        season_stats = PIPELINE_REGISTRY["player_season_stats"]

        with freeze_time(IN_WINDOW):
            loose = pipelines_api._check_unmet_dependencies(season_stats, set())
            tonight = pipelines_api._check_unmet_dependencies(
                season_stats, set(), since=TONIGHT_SINCE
            )

        assert loose == []  # the reading the pre-game batch still wants
        assert tonight == ["player_game_stats"]

    def test_a_success_earlier_in_the_batch_still_counts(self, monkeypatch):
        from pipelines import PIPELINE_REGISTRY

        _only_last_night_succeeded(monkeypatch)

        with freeze_time(IN_WINDOW):
            unmet = pipelines_api._check_unmet_dependencies(
                PIPELINE_REGISTRY["team_stats"],
                {"player_game_stats", "game_schedule"},
                since=TONIGHT_SINCE,
            )

        assert unmet == []

    def test_the_batch_hands_its_night_to_the_dependency_check(
        self, client, batches, alerts, monkeypatch
    ):
        from pipelines.extractors.nba_api import NBAApiExtractor

        dispatched = []

        def fake_background(job_id, **kwargs):
            dispatched.append(kwargs)
            return asyncio.sleep(0)

        _ran(monkeypatch, set())
        monkeypatch.setattr(PipelineRun, "is_running", classmethod(lambda cls, n, **kw: False))
        monkeypatch.setattr(PipelineRun, "count_since", classmethod(lambda cls, n, c: 0))
        monkeypatch.setattr(NBAApiExtractor, "check_all_games_final", lambda self, d: True)
        monkeypatch.setattr(pipelines_api, "probe_espn_watermark", lambda: None)
        monkeypatch.setattr(pipelines_api, "_run_pipelines_background", fake_background)

        with freeze_time(IN_WINDOW):
            res = client.post(PATH, headers=_headers(), json=_slate_final())

        assert "triggered" in res.json()["message"]
        assert len(dispatched) == 1
        assert dispatched[0]["dependencies_since"] == TONIGHT_SINCE
        assert "player_season_stats" in dispatched[0]["pipeline_names"]

    def test_a_forced_batch_keeps_the_date_cutoff(self, client, batches, alerts, monkeypatch):
        """A backfill has no window; its dependencies are judged by the date given."""
        dispatched = []

        def fake_background(job_id, **kwargs):
            dispatched.append(kwargs)
            return asyncio.sleep(0)

        monkeypatch.setattr(pipelines_api, "_run_pipelines_background", fake_background)

        with freeze_time(IN_WINDOW):
            client.post(PATH, headers=_headers(), params={"date": "2026-03-01"})

        assert dispatched[0]["dependencies_since"] is None

    def test_a_forced_run_on_a_day_without_games_keeps_the_date_cutoff(
        self, client, batches, alerts, monkeypatch
    ):
        """No games, no window to count "tonight" from."""
        dispatched = []

        def fake_background(job_id, **kwargs):
            dispatched.append(kwargs)
            return asyncio.sleep(0)

        monkeypatch.setattr(
            Game, "get_latest_game_time_on_date", classmethod(lambda cls, d: None)
        )
        monkeypatch.setattr(pipelines_api, "_run_pipelines_background", fake_background)

        with freeze_time(IN_WINDOW):
            client.post(PATH, headers=_headers(), params={"force": "true"})

        assert dispatched[0]["dependencies_since"] is None

    def test_a_forced_rerun_of_tonights_batch_still_holds_the_dependents(
        self, client, batches, alerts, monkeypatch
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
            await run_batch(job.job_id, **(dispatched[0] | {"batch_id": None}))
            job = await manager.get_job(job.job_id)
            return {name: result.status for name, result in job.results.items()}

        with freeze_time(IN_WINDOW):
            statuses = asyncio.run(forced_batch())

        assert statuses["player_game_stats"] == "error"
        for name in ("player_season_stats", "player_rolling_stats", "team_stats"):
            assert statuses[name] == "skipped"
            assert name not in ran

    def test_dependents_wait_for_the_game_log_and_run_once_it_lands(self, monkeypatch):
        """Two polls of one night, through the real batch runner.

        First poll: the game log is not ready, so what depends on it is
        skipped rather than run against last night's success. Second poll: it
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

        async def poll() -> dict:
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
        # both stay skipped on both polls.
        def waits_on_gate(name: str) -> bool:
            return any(PIPELINE_REGISTRY[dep].config.espn_gated or waits_on_gate(dep)
                       for dep in PIPELINE_REGISTRY[name].config.depends_on)

        waits_on_espn_gate = {name for name in names if waits_on_gate(name)}
        assert waits_on_espn_gate == {"lineup_snapshots", "move_ledger"}

        with freeze_time(IN_WINDOW):
            first = asyncio.run(poll())

        assert first["player_game_stats"] == "error"
        assert all(first[name] == "skipped" for name in waits_on_game_log)
        assert not waits_on_game_log & set(ran)
        # What does not depend on it is not held up.
        assert first["game_schedule"] == "success"

        ran.clear()
        game_log_ready["value"] = True
        with freeze_time(IN_WINDOW):
            second = asyncio.run(poll())

        assert all(status == "success" for name, status in second.items() if name not in waits_on_espn_gate)
        assert all(second[name] == "skipped" for name in waits_on_espn_gate)
        assert not waits_on_espn_gate & set(ran)
        assert ran.index("game_schedule") < ran.index("team_stats")


@pytest.mark.api
class TestAnEarlyLastTip:
    """A night whose last game tips at 9 PM ET, as on 2026-11-16.

    Counted from the tip, the window closed at 03:00 ET, 02:00 CST: the minute
    `daily_matchup_scores` is first allowed to run. The poll that should have
    written the next morning's score snapshot swept the night instead, and the
    Week desk's live scores read 0 the next evening.
    """

    @pytest.fixture
    def nine_pm(self, monkeypatch):
        monkeypatch.setattr(
            Game, "get_latest_game_time_on_date", classmethod(lambda cls, d: time(21, 0))
        )

    def test_the_snapshot_runs_after_two_central(self, client, batches, alerts, nine_pm, monkeypatch):
        from pipelines.extractors.nba_api import NBAApiExtractor

        dispatched = []

        def fake_background(job_id, **kwargs):
            dispatched.append(kwargs)
            return asyncio.sleep(0)

        _ran(monkeypatch, set())
        monkeypatch.setattr(PipelineRun, "is_running", classmethod(lambda cls, n, **kw: False))
        monkeypatch.setattr(PipelineRun, "count_since", classmethod(lambda cls, n, c: 0))
        monkeypatch.setattr(NBAApiExtractor, "check_all_games_final", lambda self, d: True)
        monkeypatch.setattr(pipelines_api, "probe_espn_watermark", lambda: None)
        monkeypatch.setattr(
            espn_watermark,
            "scoring_period_advanced",
            lambda nba_date, observed=None, succeeded_tonight=False, attempts_tonight=0: (
                GateDecision(True, "period_advanced", {})
            ),
        )
        monkeypatch.setattr(pipelines_api, "_run_pipelines_background", fake_background)

        with freeze_time("2026-03-05T08:15:00Z"):  # 02:15 CST, 03:15 ET
            res = client.post(PATH, headers=_headers())

        assert "triggered" in res.json()["message"]
        assert not [r for r in batches if r["decision"] == "window_closed"]
        assert "daily_matchup_scores" in dispatched[0]["pipeline_names"]

    def test_the_night_is_still_swept_once_the_floor_passes(
        self, client, batches, alerts, nine_pm, monkeypatch
    ):
        _ran(monkeypatch, set())

        with freeze_time("2026-03-05T09:31:00Z"):  # 03:31 CST, 04:31 ET
            client.post(PATH, headers=_headers())

        row = next(r for r in batches if r["decision"] == "window_closed")
        assert row["reason"] == "incomplete"


def _dispatches(monkeypatch) -> list[dict]:
    """The batches the endpoint starts, captured instead of run."""
    dispatched: list[dict] = []

    def fake_background(job_id, **kwargs):
        dispatched.append(kwargs)
        return asyncio.sleep(0)

    monkeypatch.setattr(pipelines_api, "_run_pipelines_background", fake_background)
    return dispatched


def _post_game_names() -> set[str]:
    from pipelines import get_pipelines_by_category
    from pipelines.config import PipelineCategory

    return {cls.config.name for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)}


STATS = {
    "player_game_stats", "player_ownership", "player_season_stats", "player_rolling_stats",
    "player_advanced_stats", "game_schedule", "team_stats",
}
AFTER_TWO_CENTRAL = {"daily_matchup_scores", "lineup_snapshots", "move_ledger", "game_plays"}


@pytest.mark.api
class TestNightLooks:
    """The night is looked at when something happens or comes due, never on a poll.

    `slate.final` (live stats: every game final and stored) starts it; each look
    sets the night's next `post_game.due`, and the end of each batch looks again.
    """

    def test_slate_final_runs_the_stats_and_sets_the_night_due_at_two_central(
        self, client, batches, alerts, bus, monkeypatch
    ):
        from pipelines.extractors.nba_api import NBAApiExtractor

        dispatched = _dispatches(monkeypatch)
        _ran(monkeypatch, set())
        asked = []
        monkeypatch.setattr(NBAApiExtractor, "check_all_games_final", lambda self, d: asked.append(d) or False)

        # 00:50 ET, before the window's estimated opening: live stats' word is enough.
        with freeze_time("2026-03-05T05:50:00Z"):
            res = client.post(PATH, headers=_headers(), json=_slate_final())

        assert "triggered" in res.json()["message"]
        assert asked == []
        assert set(dispatched[0]["pipeline_names"]) == STATS
        assert dispatched[0]["dependencies_since"] == TONIGHT_SINCE
        # The batch's end looks again (and that look sets the snapshot's 02:00 CST gate,
        # 08:00Z); this due time is for a batch that never ends: 30 minutes on, in the window.
        assert bus.due("post_game.due") == [
            ({"dates": ["2026-03-04"]}, datetime(2026, 3, 5, 6, 20, tzinfo=timezone.utc))
        ]
        row = next(r for r in batches if r["decision"] == "dispatched")
        assert row["pipelines"]["daily_matchup_scores"]["reason"] == "time_gated"
        assert row["pipelines"]["move_ledger"] == {
            "decision": "skip", "reason": "waiting_on_dependencies", "unmet": ["lineup_snapshots"]
        }

    @pytest.mark.parametrize("now, recover_at", [
        # 03:05 CST: 30 minutes on is past the 03:30 close, 15 is inside it.
        ("2026-03-05T09:05:00Z", datetime(2026, 3, 5, 9, 20, tzinfo=timezone.utc)),
        # 03:20 CST: neither fits; the sweep a minute past the close.
        ("2026-03-05T09:20:00Z", datetime(2026, 3, 5, 9, 31, tzinfo=timezone.utc)),
    ])
    def test_a_dispatch_near_the_close_recovers_inside_it_if_it_can(
        self, client, batches, alerts, bus, monkeypatch, now, recover_at
    ):
        dispatched = _dispatches(monkeypatch)
        _ran(monkeypatch, _post_game_names() - {"game_schedule"})
        monkeypatch.setattr(
            espn_watermark,
            "scoring_period_advanced",
            lambda nba_date, observed=None, succeeded_tonight=False, attempts_tonight=0: (
                GateDecision(False, "period_unchanged_already_ran", {"espn_period": 55})
            ),
        )
        monkeypatch.setattr(post_game, "night_period", lambda night: 54)

        batches.begun.add(NBA_DATE)
        with freeze_time(now):
            client.post(PATH, headers=_headers(), json=_due_look())

        assert dispatched[0]["pipeline_names"] == ["game_schedule"]
        assert bus.due("post_game.due") == [({"dates": ["2026-03-04"]}, recover_at)]

    def test_a_next_look_that_cannot_be_set_fails_the_call(self, client, batches, alerts, bus, monkeypatch):
        """Nothing else would look again: a 503, so gofer sends the event again."""
        dispatched = _dispatches(monkeypatch)
        _ran(monkeypatch, STATS)
        bus.unwritable.add("post_game.due")

        batches.begun.add(NBA_DATE)
        with freeze_time("2026-03-05T06:00:00Z"):   # before 02:00 CST: the snapshot waits for its gate
            res = client.post(PATH, headers=_headers(), json=_due_look())

        assert res.status_code == 503
        assert dispatched == []
        assert not [r for r in batches if r["decision"] == "all_skipped"]

    def test_a_batch_that_cannot_set_its_recovery_look_is_not_started(
        self, client, batches, alerts, bus, monkeypatch
    ):
        dispatched = _dispatches(monkeypatch)
        _ran(monkeypatch, set())
        bus.unwritable.add("post_game.due")

        with freeze_time("2026-03-05T05:50:00Z"):
            res = client.post(PATH, headers=_headers(), json=_slate_final())

        assert res.status_code == 503
        assert dispatched == []

    def test_the_two_central_gate_is_the_morning_after_not_the_hour(
        self, client, batches, alerts, bus, monkeypatch
    ):
        """At 23:45 CST on 2026-12-12 the snapshot ran: 23:45 is past 02:00 as a time of day."""
        dispatched = _dispatches(monkeypatch)
        _ran(monkeypatch, set())

        with freeze_time("2026-03-05T05:45:00Z"):   # 23:45 CST on the 4th
            client.post(PATH, headers=_headers(), json=_slate_final())

        assert not AFTER_TWO_CENTRAL & set(dispatched[0]["pipeline_names"])

    def test_a_due_look_names_its_night(self, client, batches, alerts, bus, monkeypatch):
        """At 07:00 ET the game date is the 5th; the due event for the 4th still looks at the 4th."""
        _ran(monkeypatch, set())

        with freeze_time("2026-03-05T12:00:00Z"):
            client.post(PATH, headers=_headers(), json=_due_look())

        row = next(r for r in batches if r["decision"] == "window_closed")
        assert row["nba_date"] == NBA_DATE

    def test_a_failed_run_is_retried_fifteen_minutes_after_it_started(
        self, client, batches, alerts, bus, monkeypatch
    ):
        dispatched = _dispatches(monkeypatch)
        _ran(monkeypatch, STATS - {"player_game_stats", "player_season_stats", "player_rolling_stats", "team_stats"})
        failed = datetime(2026, 3, 5, 5, 55)
        monkeypatch.setattr(
            PipelineRun, "last_run_since",
            classmethod(lambda cls, n, c: (failed, "failed") if n == "player_game_stats" else None),
        )

        batches.begun.add(NBA_DATE)   # the night's first look was live stats' slate.final
        with freeze_time("2026-03-05T06:00:00Z"):
            res = client.post(PATH, headers=_headers(), json=_due_look())

        assert dispatched == []
        assert "looks again at 01:10 ET" in res.json()["message"]
        assert bus.due("post_game.due") == [
            ({"dates": ["2026-03-04"]}, datetime(2026, 3, 5, 6, 10, tzinfo=timezone.utc))
        ]
        row = next(r for r in batches if r["decision"] == "all_skipped")
        assert row["reason"] == "time_gated"
        assert row["pipelines"]["player_game_stats"]["reason"] == "retry_after_failure"
        # What depends on the game log waits on it, with no time of its own.
        for name in ("player_season_stats", "player_rolling_stats", "team_stats"):
            assert row["pipelines"][name]["reason"] == "waiting_on_dependencies"

    def test_an_aware_start_from_postgres_is_read_as_utc(
        self, client, batches, alerts, bus, monkeypatch
    ):
        # nba.pipeline_runs.started_at is timestamptz, so a real read is aware.
        dispatched = _dispatches(monkeypatch)
        _ran(monkeypatch, STATS - {"player_game_stats", "player_season_stats", "player_rolling_stats", "team_stats"})
        failed = datetime(2026, 3, 5, 5, 55, tzinfo=timezone.utc)
        monkeypatch.setattr(
            PipelineRun, "last_run_since",
            classmethod(lambda cls, n, c: (failed, "failed") if n == "player_game_stats" else None),
        )

        batches.begun.add(NBA_DATE)
        with freeze_time("2026-03-05T06:00:00Z"):
            res = client.post(PATH, headers=_headers(), json=_due_look())

        assert res.status_code == 200
        assert dispatched == []
        assert bus.due("post_game.due") == [
            ({"dates": ["2026-03-04"]}, datetime(2026, 3, 5, 6, 10, tzinfo=timezone.utc))
        ]

    def test_the_look_that_finds_everything_run_closes_the_night(
        self, client, batches, alerts, bus, monkeypatch
    ):
        dispatched = _dispatches(monkeypatch)
        _ran(monkeypatch, _post_game_names())
        monkeypatch.setattr(
            espn_watermark,
            "scoring_period_advanced",
            lambda nba_date, observed=None, succeeded_tonight=False, attempts_tonight=0: (
                GateDecision(False, "period_unchanged_already_ran", {"espn_period": 55})
            ),
        )
        # The night is ESPN's period 54: every team stored 55, so tonight's batch is in.
        monkeypatch.setattr(post_game, "night_period", lambda night: 54)

        batches.begun.add(NBA_DATE)   # the night's first look was live stats' slate.final
        with freeze_time("2026-03-05T08:05:00Z"):   # 02:05 CST
            res = client.post(PATH, headers=_headers(), json=_due_look())

        assert dispatched == []
        assert "already completed" in res.json()["message"]
        closing = next(r for r in batches if r["decision"] == "window_closed")
        assert closing["reason"] == "complete" and alerts.events == []
        assert bus.cancelled("post_game.due") == [{"dates": ["2026-03-04"]}]
        # The next game night's fallback look: its window opens at 00:30 ET on the 7th, plus an hour.
        assert bus.due("post_game.due") == [
            ({"dates": ["2026-03-06"]}, datetime(2026, 3, 7, 6, 30, tzinfo=timezone.utc))
        ]

    def test_a_next_night_already_begun_is_left_alone(self, client, batches, alerts, bus, monkeypatch):
        _ran(monkeypatch, set())
        batches.begun.add(NEXT_NIGHT)

        with freeze_time(AFTER_WINDOW):
            client.post(PATH, headers=_headers(), json=_due_look())

        assert bus.due("post_game.due") == []

    def test_espn_not_landed_waits_no_later_than_the_fallback(self, client, batches, alerts, bus, monkeypatch):
        dispatched = _dispatches(monkeypatch)
        _ran(monkeypatch, STATS | {"game_plays"})   # it runs from 02:00, on no gate
        monkeypatch.setattr(
            espn_watermark,
            "scoring_period_advanced",
            lambda nba_date, observed=None, succeeded_tonight=False, attempts_tonight=0: (
                GateDecision(False, "period_unchanged", {"espn_period": 55})
            ),
        )

        batches.begun.add(NBA_DATE)   # the night's first look was live stats' slate.final
        with freeze_time("2026-03-05T08:20:00Z"):   # 02:20 CST: the fallback is at 02:30
            client.post(PATH, headers=_headers(), json=_due_look())

        assert dispatched == []
        assert bus.due("post_game.due") == [
            ({"dates": ["2026-03-04"]}, datetime(2026, 3, 5, 8, 30, tzinfo=timezone.utc))
        ]
        row = next(r for r in batches if r["decision"] == "all_skipped")
        assert row["pipelines"]["daily_matchup_scores"]["espn"] == {"espn_period": 55}

    def test_after_a_fallback_run_espn_is_watched_until_the_window_closes(
        self, client, batches, alerts, bus, monkeypatch
    ):
        _ran(monkeypatch, _post_game_names())
        monkeypatch.setattr(
            espn_watermark,
            "scoring_period_advanced",
            lambda nba_date, observed=None, succeeded_tonight=False, attempts_tonight=0: (
                GateDecision(False, "period_unchanged_already_ran", {"espn_period": 54})
            ),
        )
        # The night is ESPN's period 54 and ESPN is still on it: the fallback's run
        # stored the old period, and tonight's batch is still to come.
        monkeypatch.setattr(post_game, "night_period", lambda night: 54)

        batches.begun.add(NBA_DATE)   # the night's first look was live stats' slate.final
        with freeze_time("2026-03-05T09:20:00Z"):   # 03:20 CST; the window closes 03:30 CST
            client.post(PATH, headers=_headers(), json=_due_look())

        # Fifteen minutes on would pass the close, so the close (and a minute) it is.
        assert bus.due("post_game.due") == [
            ({"dates": ["2026-03-04"]}, datetime(2026, 3, 5, 9, 31, tzinfo=timezone.utc))
        ]
        assert not [r for r in batches if r["decision"] == "window_closed"]

    def test_a_night_that_never_stored_its_season_lines_sets_the_boards_due_at_ten(
        self, client, batches, alerts, bus, monkeypatch
    ):
        _ran(monkeypatch, _post_game_names() - {"player_season_stats"})

        with freeze_time(AFTER_WINDOW):
            client.post(PATH, headers=_headers(), json=_due_look())

        assert bus.due("daily_rankings.due") == [
            ({"dates": ["2026-03-05"]}, datetime(2026, 3, 5, 15, 0, tzinfo=timezone.utc))
        ]


@pytest.mark.api
class TestTheEndOfABatch:
    """What a post-game batch's end starts: the night's game logs once, and the next look."""

    def test_the_end_runs_when_the_batch_record_cannot_be_closed(self, monkeypatch):
        """No connection for the batch's record (checked out before close runs): its end still runs."""
        from schemas.pipeline import PipelineResult

        async def fake_run_pipeline(name, date_override=None, nba_date=None):
            return PipelineResult(status="success", message=name, started_at="2026-03-05T06:00:00")

        async def no_connection(fn, *args, **kwargs):
            if fn is PipelineBatch.close:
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


    def _end(self, monkeypatch, succeeded: set[str], ran_tonight: set[str], *, look_again=True, since=TONIGHT_SINCE):
        async def poke(why):
            self.poked.append(why)
            return True

        self.poked = []
        monkeypatch.setattr(pipelines_api, "poke_engine", poke)
        _ran(monkeypatch, ran_tonight)
        monkeypatch.setattr(pipelines_api, "run_in_db_thread", _in_a_thread)
        asyncio.run(pipelines_api._after_post_game_batch(NBA_DATE, since, succeeded, look_again=look_again))

    def test_the_batch_that_completes_the_game_logs_records_them_and_looks_again(self, bus, monkeypatch):
        with freeze_time("2026-03-05T06:00:00Z"):   # 01:00 ET, before the morning's boards are due
            self._end(monkeypatch, {"player_game_stats", "player_season_stats"}, STATS)

        assert bus.emitted("game_logs.stored") == [{"dates": ["2026-03-04"]}]
        assert bus.due("daily_rankings.due") == []
        assert bus.due("post_game.due") == [
            ({"dates": ["2026-03-04"]}, datetime(2026, 3, 5, 6, 0, tzinfo=timezone.utc))
        ]

    def test_season_lines_after_the_day_turn_set_the_boards_due_now(self, bus, monkeypatch):
        with freeze_time("2026-03-05T08:20:00Z"):   # 03:20 ET: the 03:15 build has been and waited
            self._end(monkeypatch, {"player_season_stats"}, STATS)

        assert bus.emitted("game_logs.stored") == [{"dates": ["2026-03-04"]}]
        assert bus.due("daily_rankings.due") == [
            ({"dates": ["2026-03-05"]}, datetime(2026, 3, 5, 8, 20, tzinfo=timezone.utc))
        ]

    def test_a_batch_that_leaves_the_season_lines_unwritten_records_nothing(self, bus, monkeypatch):
        with freeze_time("2026-03-05T06:00:00Z"):
            self._end(monkeypatch, {"player_game_stats"}, {"player_game_stats"})

        assert bus.emitted("game_logs.stored") == []

    def test_a_later_batch_records_the_game_logs_no_more(self, bus, monkeypatch):
        bus.on_bus.append(("game_logs.stored", {"dates": ["2026-03-04"]}))
        with freeze_time("2026-03-05T08:20:00Z"):
            self._end(monkeypatch, {"daily_matchup_scores", "lineup_snapshots", "move_ledger"}, _post_game_names())

        assert bus.emitted("game_logs.stored") == []
        assert bus.due("daily_rankings.due") == []
        assert len(bus.due("post_game.due")) == 1

    def test_a_later_batch_records_the_game_logs_a_restart_lost(self, bus, monkeypatch):
        """The batch that stored them died before its end: the next batch's end records them."""
        with freeze_time("2026-03-05T08:20:00Z"):   # 03:20 ET, past the day turn
            self._end(monkeypatch, {"daily_matchup_scores", "lineup_snapshots", "move_ledger"}, _post_game_names())

        assert bus.emitted("game_logs.stored") == [{"dates": ["2026-03-04"]}]
        assert bus.due("daily_rankings.due") == [
            ({"dates": ["2026-03-05"]}, datetime(2026, 3, 5, 8, 20, tzinfo=timezone.utc))
        ]

    def test_a_forced_batch_that_rewrote_them_records_them_again(self, bus, monkeypatch):
        bus.on_bus.append(("game_logs.stored", {"dates": ["2026-03-04"]}))
        with freeze_time("2026-03-05T08:20:00Z"):
            self._end(monkeypatch, {"player_game_stats", "player_season_stats"}, STATS, look_again=False)

        assert bus.emitted("game_logs.stored") == [{"dates": ["2026-03-04"]}]
        assert self.poked == ["the game logs of 2026-03-04 were stored again"]

    def test_a_batch_that_left_the_game_logs_alone_doesnt_poke_the_engine(self, bus, monkeypatch):
        with freeze_time("2026-03-05T08:20:00Z"):
            self._end(monkeypatch, {"lineup_snapshots"}, _post_game_names(), look_again=False)

        assert self.poked == [] and bus.emitted("game_logs.stored") == []

    def test_a_forced_batch_records_the_game_logs_but_sets_nothing_due(self, bus, monkeypatch):
        with freeze_time("2026-03-05T08:20:00Z"):
            self._end(monkeypatch, {"player_game_stats", "player_season_stats"}, set(), look_again=False, since=None)

        assert bus.emitted("game_logs.stored") == [{"dates": ["2026-03-04"]}]
        assert bus.due("post_game.due") == [] and bus.due("daily_rankings.due") == []
