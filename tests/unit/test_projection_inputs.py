"""What the preseason projection is asked with, read and checked here: the fitted coefficients on
file, a season of history as the pipeline stores it, a return date as games left, and the seed of
curated adjustments. The committed file is checked for shape, not for its values: the engine fits
it (features, `replay preseason`)."""

import json
from datetime import date

import pytest

from pipelines.season_history import history_record
from services.facts.projection_inputs import COEFFICIENTS_PATH, adjustment_of, per_day_calendar
from services.facts.projection_shapes import Coefficients, season_label, season_start, team_games_after

pytestmark = pytest.mark.unit


def test_season_labels():
    assert season_start("2025-26") == 2025
    assert season_label(2025) == "2025-26"
    assert season_label(2099) == "2099-00"


def test_committed_coefficients_load_and_cover_every_bucket():
    doc = json.loads(COEFFICIENTS_PATH.read_text())
    coeffs = Coefficients.from_json(doc)
    assert {"exp1", "exp2", "exp3"} <= set(coeffs.curve)
    assert {f"age{a}" for a in range(24, 36)} <= set(coeffs.curve)
    assert len(coeffs.gp_beta) == 9
    assert tuple(coeffs.weights) == (7.0, 2.0, 1.0)
    assert doc["backtest"]["model"]["fpts_pg_mae"] < doc["backtest"]["last_season_line"]["fpts_pg_mae"]


class TestPipelineHelpers:
    def test_history_record_maps_totals_and_usage(self):
        total = {"PLAYER_ID": 203999, "PLAYER_NAME": "Nikola Jokic", "TEAM_ABBREVIATION": "DEN",
                 "AGE": 30.0, "GP": 65, "MIN": 2261.4, "PTS": 1914, "REB": 810, "AST": 646,
                 "STL": 90, "BLK": 45, "TOV": 216, "FGM": 700, "FGA": 1200, "FG3M": 120, "FG3A": 300,
                 "FTM": 390, "FTA": 480, "OREB": 180, "DREB": 630, "DD2": 55, "TD3": 30}
        rec = history_record("2025-26", total, {"USG_PCT": 0.3021}, 2015)
        assert rec["player_id"] == 203999 and rec["season"] == "2025-26"
        assert rec["gp"] == 65 and rec["min"] == 2261.4 and rec["dd2"] == 55
        assert rec["usg_pct"] == 0.302 and rec["from_year"] == 2015

    def test_history_record_skips_players_without_games(self):
        assert history_record("2025-26", {"PLAYER_ID": 1, "GP": 0}, None, None) is None
        assert history_record("2025-26", {"GP": 5}, None, None) is None

    def test_team_games_after_a_return_date(self):
        per_day = {date(2027, 1, 1): frozenset({"MIA", "BOS"}), date(2027, 1, 3): frozenset({"MIA"}),
                   date(2026, 12, 30): frozenset({"MIA"})}
        assert team_games_after(date(2027, 1, 1), per_day, "MIA") == 2
        assert team_games_after(date(2027, 1, 1), per_day, None) is None

    def test_real_calendar_parses_and_adjustment_resolves_a_return_date(self):
        per_day = per_day_calendar("2026-27")
        if not per_day:
            pytest.skip("2026-27 calendar not on disk")
        assert sum(1 for teams in per_day.values() if "PHX" in teams) >= 80

        class Rec:
            id = 7
            minutes = None
            games = None
            return_date = date(2027, 1, 1)
            usage = None
            rates = None

        adj = adjustment_of(Rec(), "PHX", per_day)
        assert 30 <= adj.games_available <= 50


class TestSeedRows:
    def _parse(self, **row):
        from scripts.seed_projection_adjustments import parse_row

        base = {"player": "X", "kind": "role", "minutes": "", "games": "", "return_date": "",
                "usage": "", "note": "why", "source_url": ""}
        base.update(row)
        return parse_row(base)

    def test_numbers_and_dates_parse(self):
        f = self._parse(minutes="30", games="68", return_date="2027-01-05", usage="0.95")
        assert f == {"kind": "role", "note": "why", "source_url": None, "minutes": 30.0, "games": 68,
                     "return_date": date(2027, 1, 5), "usage": 0.95}

    @pytest.mark.parametrize("row", [dict(kind="guess", games="60"), dict(), dict(games="60", note=" ")])
    def test_bad_rows_are_refused(self, row):
        with pytest.raises(ValueError):
            self._parse(**row)

    def test_the_committed_seed_parses(self):
        import csv
        from pathlib import Path

        from scripts.seed_projection_adjustments import parse_row

        path = Path(__file__).resolve().parents[2] / "seeds" / "projection_adjustments_2026_27.csv"
        rows = list(csv.DictReader(path.open(newline="")))
        assert len(rows) >= 40
        for row in rows:
            parse_row(row)


class TestSeedIdempotence:
    def _live(self, **over):
        from decimal import Decimal
        from types import SimpleNamespace

        base = dict(kind="role", minutes=Decimal("30.0"), games=None, return_date=None,
                    usage=Decimal("0.950"), rates=None, note="why", source_url=None)
        base.update(over)
        return SimpleNamespace(**base)

    def test_an_identical_row_is_left_alone(self):
        from scripts.seed_projection_adjustments import same_as_live

        fields = {"kind": "role", "minutes": 30.0, "usage": 0.95, "note": "why", "source_url": None}
        assert same_as_live(self._live(), fields)

    @pytest.mark.parametrize("change", [
        {"usage": 0.93}, {"minutes": 31.0}, {"games": 60}, {"note": "another reason"},
        {"rates": {"ast": 0.9}}, {"kind": "trade"},
    ])
    def test_any_changed_field_is_a_new_version(self, change):
        from scripts.seed_projection_adjustments import same_as_live

        fields = {"kind": "role", "minutes": 30.0, "usage": 0.95, "note": "why", "source_url": None}
        fields.update(change)
        assert not same_as_live(self._live(), fields)

    def test_no_live_row_is_always_a_write(self):
        from scripts.seed_projection_adjustments import same_as_live

        assert not same_as_live(None, {"kind": "role", "games": 60, "note": "x"})
