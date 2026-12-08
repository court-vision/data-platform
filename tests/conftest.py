import os
from datetime import date, time

import pytest
from freezegun import freeze_time


# Ensure required env vars exist before importing app modules.
os.environ.setdefault("DATABASE_URL", "postgresql://cv:cv@localhost:5432/cv_test")
os.environ.setdefault("PIPELINE_API_TOKEN", "test-token")
# Deterministic season for the suite (settings would derive it from today's date)
os.environ.setdefault("NBA_SEASON", "2025-26")


# ---------------------------------------------------------------------------
# The season's game log. player_game_stats reads it after every night's own
# lines, to find the ones the NBA has corrected (pipelines/game_log_corrections.py).
# A test that is not about that gets an empty log rather than calls to
# stats.nba.com; one that is sets `pipeline.nba_extractor.get_game_logs_between`.
# The log is read a span of nights at a time with a pause between requests,
# which no test waits for. Nor does a test read a box score off the network.
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def no_season_game_log():
    import pandas as pd

    from pipelines.extractors.nba_api import NBAApiExtractor

    # Its own patcher, not the `monkeypatch` fixture: asking for that here would
    # set it up before every test module's own autouse fixtures, and so undo a
    # test's patches after theirs have finished (tests/api/test_pipeline_auth.py
    # reloads a module on the way out, and needs the environment back first).
    real = NBAApiExtractor.get_game_logs_between
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(NBAApiExtractor, "get_game_logs_between", lambda self, *_a, **_k: pd.DataFrame())
        patch.setattr("pipelines.game_log_corrections.PAUSE_BETWEEN_READS", 0)
        # The season stats' nightly batch run ends by asking box scores about
        # lines the totals disagree with (pipelines/box_score_settlement.py).
        # No test asks a real one: a test of that pass gives its pipeline the
        # box scores it means (tests/integration/test_box_score_settlement_pipeline.py).
        patch.setattr("pipelines.player_season_stats.PlayerSeasonStatsPipeline._box_scores", lambda self, ctx: [])
        # The method itself, for the tests of it (tests/unit/test_nba_api_patch.py).
        yield real


# ---------------------------------------------------------------------------
# Ops alerts: a recording AlertService with a webhook configured, installed as
# the process singleton. `alerts.events` are the AlertEvents that were sent
# (after dedupe), `alerts.payloads` the webhook bodies; nothing leaves the box.
# ---------------------------------------------------------------------------


@pytest.fixture
def alerts(monkeypatch):
    from pydantic import SecretStr

    from core.settings import settings
    from services import alert_service as alert_module
    from services.alert_service import AlertService

    class RecordingAlertService(AlertService):
        def __init__(self):
            super().__init__(settings, post=self._record)
            self.events = []
            self.payloads = []

        def notify(self, event):
            sent = super().notify(event)
            if sent:
                self.events.append(event)
            return sent

        def _record(self, url, payload):
            self.payloads.append((url, payload))

        def keys(self):
            return [event.key for event in self.events]

    monkeypatch.setattr(settings, "alert_webhook_url", SecretStr("https://hooks.test/cv-alerts"))
    monkeypatch.setattr(settings, "alert_webhook_format", "discord")
    monkeypatch.setattr(settings, "alerts_enabled", True)
    service = RecordingAlertService()
    monkeypatch.setattr(alert_module, "_service", service)
    return service


# ---------------------------------------------------------------------------
# Time-freezing fixtures for testing self-gating logic
# ---------------------------------------------------------------------------


@pytest.fixture
def freeze_post_game_window():
    """
    Freeze time to a post-game window: 1:00 AM ET on March 5, 2026.
    NBA date = March 4 (before 6 AM ET).
    Latest game started at 10 PM ET → estimated end 12:30 AM → window open.
    """
    with freeze_time("2026-03-05T06:00:00Z"):  # 1:00 AM ET (UTC-5)
        yield date(2026, 3, 4)  # yields the NBA date


@pytest.fixture
def freeze_pre_game_window():
    """
    Freeze time to a pre-game window: 5:30 PM ET on March 4, 2026.
    NBA date = March 4 (after 6 AM ET).
    First game at 7:30 PM ET → 150 min window opens at 5:00 PM.
    """
    with freeze_time("2026-03-04T22:30:00Z"):  # 5:30 PM ET (UTC-5)
        yield date(2026, 3, 4)


@pytest.fixture
def freeze_live_game_time():
    """
    Freeze time to during games: 9:00 PM ET on March 4, 2026.
    NBA date = March 4. Games in progress.
    """
    with freeze_time("2026-03-05T02:00:00Z"):  # 9:00 PM ET (UTC-5)
        yield date(2026, 3, 4)


@pytest.fixture
def freeze_no_game_morning():
    """
    Freeze time to 10:00 AM ET on March 4, 2026.
    NBA date = March 4. Well before any game windows.
    """
    with freeze_time("2026-03-04T15:00:00Z"):  # 10:00 AM ET (UTC-5)
        yield date(2026, 3, 4)


# ---------------------------------------------------------------------------
# Game schedule data for testing
# ---------------------------------------------------------------------------


SAMPLE_GAME_SCHEDULES = {
    "no_games": [],
    "single_early_game": [
        {
            "game_id": "0022500100",
            "game_date": date(2026, 3, 4),
            "season": "2025-26",
            "home_team_id": "GSW",
            "away_team_id": "LAL",
            "status": "scheduled",
            "start_time_et": time(19, 0),  # 7:00 PM
        },
    ],
    "typical_night": [
        {
            "game_id": "0022500101",
            "game_date": date(2026, 3, 4),
            "season": "2025-26",
            "home_team_id": "GSW",
            "away_team_id": "LAL",
            "status": "scheduled",
            "start_time_et": time(19, 30),  # 7:30 PM
        },
        {
            "game_id": "0022500102",
            "game_date": date(2026, 3, 4),
            "season": "2025-26",
            "home_team_id": "BOS",
            "away_team_id": "MIA",
            "status": "scheduled",
            "start_time_et": time(20, 0),  # 8:00 PM
        },
        {
            "game_id": "0022500103",
            "game_date": date(2026, 3, 4),
            "season": "2025-26",
            "home_team_id": "DEN",
            "away_team_id": "PHX",
            "status": "scheduled",
            "start_time_et": time(22, 0),  # 10:00 PM
        },
    ],
    "games_completed": [
        {
            "game_id": "0022500101",
            "game_date": date(2026, 3, 4),
            "season": "2025-26",
            "home_team_id": "GSW",
            "away_team_id": "LAL",
            "status": "final",
            "start_time_et": time(19, 30),
            "home_score": 120,
            "away_score": 115,
        },
        {
            "game_id": "0022500102",
            "game_date": date(2026, 3, 4),
            "season": "2025-26",
            "home_team_id": "BOS",
            "away_team_id": "MIA",
            "status": "final",
            "start_time_et": time(20, 0),
            "home_score": 108,
            "away_score": 102,
        },
        {
            "game_id": "0022500103",
            "game_date": date(2026, 3, 4),
            "season": "2025-26",
            "home_team_id": "DEN",
            "away_team_id": "PHX",
            "status": "final",
            "start_time_et": time(22, 0),
            "home_score": 115,
            "away_score": 110,
        },
    ],
}

