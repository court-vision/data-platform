"""The season the settings give: derived from today, pinned by the environment, and what cv-core is told."""

import pytest
from pydantic import ValidationError

from core.settings import Settings, settings
from cv_core import crypto, season as s


@pytest.mark.unit
def test_settings_derive_season_and_espn_year_from_today(monkeypatch):
    monkeypatch.delenv("NBA_SEASON", raising=False)
    monkeypatch.delenv("ESPN_YEAR", raising=False)
    cfg = Settings(_env_file=None)
    assert cfg.nba_season == s.season_key()
    assert cfg.espn_year == s.espn_year_for(cfg.nba_season)


@pytest.mark.unit
def test_settings_env_overrides_remain(monkeypatch):
    monkeypatch.setenv("NBA_SEASON", "2024-25")
    monkeypatch.delenv("ESPN_YEAR", raising=False)
    cfg = Settings(_env_file=None)
    assert (cfg.nba_season, cfg.espn_year) == ("2024-25", 2025)

    monkeypatch.setenv("ESPN_YEAR", "2031")
    cfg = Settings(_env_file=None)
    assert (cfg.nba_season, cfg.espn_year) == ("2024-25", 2031)


@pytest.mark.unit
def test_settings_reject_malformed_season(monkeypatch):
    monkeypatch.setenv("NBA_SEASON", "2026-2027")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)


@pytest.mark.unit
def test_cv_core_reads_the_season_and_the_keys_from_the_settings(monkeypatch):
    monkeypatch.setattr(settings, "nba_season", "2024-25")
    assert s.current_season() == "2024-25"

    monkeypatch.setattr(settings, "credential_keys", "")
    crypto.reset_cache()
    assert not crypto.is_enabled()
