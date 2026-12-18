"""
What the dashboard knows about a pipeline comes from its `PipelineConfig`.

It used to come from two dicts in `api/v1/dashboard.py`, keyed by pipeline name
and kept by hand. `preseason_market` was registered without being added to
either, so its card had a Run button that posted nowhere and never picked up
its cron runs. These tests make that a failure at the registry instead.
"""

import pytest
from fastapi.routing import iter_route_contexts

import main
import main_public
from api.v1.dashboard import PIPELINE_ROUTE_PREFIX, trigger_accepts_date, trigger_endpoint
from pipelines import PIPELINE_REGISTRY, PipelineCategory, PipelineConfig
from pipelines.config import CATEGORY_CRON_JOBS

# cron-runner's job names (internal/jobs/registry.go on its main). A separate
# repo, so this list is a copy: a typo in `cron_job=` fails nothing at runtime,
# the dashboard just never finds that pipeline's cron runs.
CRON_RUNNER_JOBS = {
    "pre-game",
    "live-stats",
    "post-game",
    "schedule-sync",
    "playoffs",
    "preseason-market",
    "availability",
    "news",
    "daily-rankings",
    # trigger runner step 2 (cron-runner#12): the event jobs that start these two pipelines
    "news-claims",
    "analyst",
    # the last no-op triggers retired (backend migration 0075): player-profiles' own daily clock
    "player-profiles",
    # scheduled-pickups, dime-checkins, dime-asks and question-retention call the backend since step 3
    # (cron-runner#15), like dime-events and late-scratch: no pipeline here is theirs.
}

# SCHEDULED pipelines that no cron-runner job fires (manual trigger only).
UNSCHEDULED = {"season_history"}


def _post_paths(app) -> set[str]:
    # iter_route_contexts: app.routes holds included routers as tree nodes
    return {
        route.path
        for route in iter_route_contexts(app.routes)
        if "POST" in (route.methods or ())
    }


REGISTERED = sorted(PIPELINE_REGISTRY.items())
SCHEDULED = [(n, c) for n, c in REGISTERED if c.config.category == PipelineCategory.SCHEDULED]
BATCHED = [(n, c) for n, c in REGISTERED if c.config.category != PipelineCategory.SCHEDULED]


@pytest.mark.api
class TestTriggerRoutes:
    @pytest.mark.parametrize("name,cls", REGISTERED)
    def test_every_registered_pipeline_declares_a_trigger_slug(self, name, cls):
        assert cls.config.trigger_slug, (
            f"{name} has no trigger_slug: its dashboard card cannot run it"
        )

    @pytest.mark.parametrize("app_module", [main, main_public], ids=["private", "public"])
    @pytest.mark.parametrize("name,cls", REGISTERED)
    def test_trigger_endpoint_is_a_real_post_route(self, name, cls, app_module):
        endpoint = trigger_endpoint(cls.config)
        assert endpoint in _post_paths(app_module.app), (
            f"{name}: {endpoint} is not a POST route on {app_module.__name__}"
        )

    def test_trigger_slugs_are_unique(self):
        slugs = [cls.config.trigger_slug for cls in PIPELINE_REGISTRY.values()]
        assert len(slugs) == len(set(slugs))

    def test_a_pipeline_without_a_slug_has_no_endpoint(self):
        config = PipelineConfig(
            name="x", display_name="X", description="", target_table="nba.x",
            category=PipelineCategory.SCHEDULED,
        )
        assert trigger_endpoint(config) == ""

    def test_prefix_is_where_the_router_is_mounted(self):
        assert f"{PIPELINE_ROUTE_PREFIX}/post-game" in _post_paths(main_public.app)


@pytest.mark.api
class TestCronJobs:
    @pytest.mark.parametrize("name,cls", BATCHED)
    def test_batch_pipelines_resolve_to_their_category_job(self, name, cls):
        config = cls.config
        assert config.cron_job is None, (
            f"{name} is fired by its category's batch job; cron_job would hide that"
        )
        assert config.cron_job_name == CATEGORY_CRON_JOBS[config.category]

    @pytest.mark.parametrize("name,cls", SCHEDULED)
    def test_scheduled_pipelines_name_a_job_or_are_known_manual(self, name, cls):
        config = cls.config
        if name in UNSCHEDULED:
            assert config.cron_job_name is None
        else:
            assert config.cron_job_name, (
                f"{name} is SCHEDULED with no cron_job; add it, or list it in UNSCHEDULED"
            )

    @pytest.mark.parametrize("name,cls", REGISTERED)
    def test_cron_job_names_are_cron_runners(self, name, cls):
        job = cls.config.cron_job_name
        assert job is None or job in CRON_RUNNER_JOBS, (
            f"{name}: {job!r} is not a cron-runner job. If cron-runner gained one, "
            "add it to CRON_RUNNER_JOBS here"
        )

    def test_preseason_market_picks_up_its_cron_runs(self):
        config = PIPELINE_REGISTRY["preseason_market"].config
        assert config.cron_job_name == "preseason-market"
        assert trigger_endpoint(config) == "/v1/internal/pipelines/preseason-market"

    def test_the_backend_clock_jobs_have_no_pipeline(self):
        """The trigger runner's step 3: cron-runner calls the backend for the scheduled pickups and
        Dime's asks and check-ins, so no pipeline here picks up those jobs' runs."""
        jobs = {cls.config.cron_job_name for cls in PIPELINE_REGISTRY.values()}
        assert not jobs & {"scheduled-pickups", "dime-checkins", "dime-asks", "question-retention"}

    def test_the_event_started_pipelines_pick_up_their_own_jobs_runs(self):
        """cron-runner starts these on events now (news.to_read, boards.stored), not the feed jobs:
        their health is their own jobs' runs, never a feed tick's."""
        assert PIPELINE_REGISTRY["news_claims"].config.cron_job_name == "news-claims"
        assert PIPELINE_REGISTRY["analyst"].config.cron_job_name == "analyst"

    def test_player_profiles_picks_up_its_own_clock_s_runs(self):
        """Its own daily clock since the preseason chain runs only in its window: the only daily
        refresh of every player's team and of a new player's row."""
        config = PIPELINE_REGISTRY["player_profiles"].config
        assert config.cron_job_name == "player-profiles"
        assert trigger_endpoint(config) == "/v1/internal/pipelines/player-profiles"

    def test_availability_picks_up_its_cron_runs(self):
        config = PIPELINE_REGISTRY["availability"].config
        assert config.cron_job_name == "availability"
        assert trigger_endpoint(config) == "/v1/internal/pipelines/availability"


@pytest.mark.api
class TestDateOverride:
    """`accepts_date` tells the dashboard where a backfill date box belongs."""

    @pytest.fixture(scope="class")
    def public_paths(self):
        return main_public.app.openapi()["paths"]

    @pytest.mark.parametrize("name,cls", REGISTERED)
    def test_matches_the_route_schema(self, name, cls, public_paths):
        # FastAPI's own schema for the route is the independent source.
        params = public_paths[trigger_endpoint(cls.config)]["post"].get("parameters", [])
        in_schema = any(p["name"] == "date" and p["in"] == "query" for p in params)
        assert trigger_accepts_date(cls.config) is in_schema, name

    def test_the_three_now_only_routes(self):
        assert trigger_accepts_date(PIPELINE_REGISTRY["player_game_stats"].config) is True
        for name in ("live_game_stats", "lineup_alerts", "playoff_bracket"):
            assert trigger_accepts_date(PIPELINE_REGISTRY[name].config) is False, name

    def test_a_pipeline_without_a_route_takes_no_date(self):
        config = PipelineConfig(
            name="x", display_name="X", description="", target_table="nba.x",
            category=PipelineCategory.SCHEDULED,
        )
        assert trigger_accepts_date(config) is False


FORCED = [(n, c) for n, c in REGISTERED if c.config.force_on_run]


@pytest.mark.api
class TestForceOnRun:
    """`force_on_run` makes the dashboard's Run button post ?force=true."""

    @pytest.fixture(scope="class")
    def public_paths(self):
        return main_public.app.openapi()["paths"]

    @pytest.mark.parametrize("name,cls", FORCED)
    def test_the_route_takes_force(self, name, cls, public_paths):
        # FastAPI ignores a query parameter the route does not declare, so a
        # flag on a route without one would make Run silently do nothing new.
        params = public_paths[trigger_endpoint(cls.config)]["post"].get("parameters", [])
        assert any(p["name"] == "force" and p["in"] == "query" for p in params), name

    def test_only_the_gated_ticks_are_forced(self):
        # Their routes skip a cron tick with nothing due (no source, no unread item),
        # which made the Run button a no-op. cv-projection's route takes `force`
        # too, but there it means "outside the preseason window" - not what a
        # Run click means.
        # daily-rankings skips once the day is stored; its forced Run rebuilds the day,
        # and so does live-projection's, the first link of the same morning.
        # news-claims skips while no item is unread; its forced Run says why it asked nothing.
        assert [name for name, _ in FORCED] == [
            "availability", "daily_rankings", "live_projection", "news_claims",
        ]
