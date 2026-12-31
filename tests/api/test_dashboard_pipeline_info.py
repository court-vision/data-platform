"""What the dashboard says about a pipeline: its config, as GET /v1/dashboard/status has it."""

from dataclasses import replace

import pytest

from api.v1 import dashboard
from core.settings import settings
from pipelines import PIPELINE_REGISTRY, PipelineCategory
from schemas.dashboard import PipelineInfo


@pytest.mark.api
class TestPipelineInfo:
    @pytest.mark.parametrize("name", sorted(PIPELINE_REGISTRY))
    def test_every_registry_entry_describes_itself(self, name):
        info = dashboard.pipeline_info(name)
        assert info.name == name and info.display_name and info.target_table
        assert info.trigger_endpoint.startswith("/v1/internal/pipelines/")

    def test_gates_come_through_as_the_page_shows_them(self):
        ownership = dashboard.pipeline_info("player_ownership")
        assert ownership.category == "post_game"
        # The wall-clock gate is a string the page can print, not a time object.
        assert ownership.earliest_run_time_cst is None or len(ownership.earliest_run_time_cst) == 5
        alerts = dashboard.pipeline_info("lineup_alerts")
        assert alerts.accepts_date is False and alerts.cron_job == "pre-game"

    def test_the_run_button_forces_the_availability_tick(self):
        # Its route skips when no source is due; the page's Run must still run.
        assert dashboard.pipeline_info("availability").force_on_run is True
        assert dashboard.pipeline_info("lineup_alerts").force_on_run is False

    def test_the_pre_game_window_is_the_one_the_gate_uses(self, monkeypatch):
        # trigger_pre_game falls back to the setting, which the environment
        # can change; the page used to print a literal 150 for it.
        monkeypatch.setattr(settings, "pre_game_window_minutes", 90)
        for name, cls in PIPELINE_REGISTRY.items():
            window = dashboard.pipeline_info(name).pre_game_window_minutes
            if cls.config.category == PipelineCategory.PRE_GAME:
                assert window == (cls.config.pre_game_window_minutes or 90), name
            else:
                assert window is None, name
        assert dashboard.pipeline_info("lineup_alerts").pre_game_window_minutes == 90
        # A pipeline's own window wins over the setting. None declares one since
        # espn_injury_status (120 minutes) was retired, so one is given here.
        alerts = PIPELINE_REGISTRY["lineup_alerts"]
        monkeypatch.setattr(alerts, "config", replace(alerts.config, pre_game_window_minutes=120))
        assert dashboard.pipeline_info("lineup_alerts").pre_game_window_minutes == 120

    def test_the_timeout_nothing_enforces_is_not_presented_as_a_fact(self):
        # PipelineConfig.timeout_seconds is declared and never read: no code
        # stops a run at it. Put it back here when something does.
        assert "timeout_seconds" not in PipelineInfo.model_fields
