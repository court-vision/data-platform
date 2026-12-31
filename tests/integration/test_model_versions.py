"""
The pricing model's refits against Postgres: what the model-refit pipeline asks the engine and stores
(pipelines/model_refit.py), and which stored version the engine is told to price from
(services/facts/model_versions.py). The engine is a stand-in; its fit, its gate and how it reads this table
are tested in the features repository.
"""

from __future__ import annotations

from datetime import date

import pytest

from cv_core.db.models.nba.games import Game
from db.base import db
from db.models.nba import ModelScore, ModelVersion
from pipelines import model_refit
from pipelines.model_refit import ModelRefitPipeline
from schemas.common import ApiStatus
from services.facts import model_versions
from pipelines.context import UNASKED
from services.facts.model_versions import NoSuchVersion, NotNow
from tests.features_fakes import StandIn
from tests.schema import without

pytestmark = pytest.mark.integration

FILE = "live-2026-12-23"
WEIGHTS = {"version": FILE, "minutes": {"half_life": 5.0}}


def refit(**over) -> dict:
    held = {"base": 12.33, "idea": 12.32, "gain": 0.0011, "noise": 0.0002, "better": 8, "worse": 0, "seasons": 8,
            "reads": "better"}
    return {
        "base": FILE, "held_to": FILE, "weights": WEIGHTS,
        "moved": [{"name": "minutes.half_life", "was": 6.0, "now": 5.0, "steps": -0.36}],
        "seasons": ["2024-25", "2025-26"], "nights": 330, "lines": 50000, "verdict": "better", "passes": True,
        "board": [{"when": "tonight", "figure": "points", **held}],
        "groups": [{"by": "age", "key": "22_under", **held}], **over,
    }


class Engine(StandIn):
    def __init__(self):
        super().__init__()
        self.fitted = refit()

    def answer(self, route, body):
        if route.path == "/v1/refit":
            return self.fitted
        return {"model": FILE, "ideas": [], "earlier": []}


@pytest.fixture(autouse=True)
def engine(clean_integration_tables, monkeypatch):
    for season, day, game_id in [
        ("2017-18", date(2017, 11, 1), "0021700100"),       # before the injury reports
        ("2024-25", date(2024, 11, 1), "0022400100"),
        ("2024-25", date(2024, 11, 3), "0022400110"),
        ("2025-26", date(2025, 11, 1), "0022500100"),
        ("2026-27", date(2026, 10, 5), "0012600010"),       # preseason, and a season not started
        ("2026-27", date(2026, 10, 20), "0022600001"),
    ]:
        Game.create(game_id=game_id, game_date=day, season=season, home_team="SAS", away_team="DEN", status="final")
    stand_in = Engine()
    monkeypatch.setattr(model_refit, "engine_client_from_settings", lambda: stand_in)
    monkeypatch.setattr(model_refit, "today_et", lambda now=None: date(2026, 10, 10))
    yield stand_in
    db.execute_sql("TRUNCATE nba.model_versions RESTART IDENTITY")


def _stored(**over) -> int:
    return ModelVersion.create(**refit(**over)).id


def _in_force():
    return model_versions.listing(FILE).in_force


def test_a_refit_is_asked_for_on_the_seasons_played_and_stored_unadopted(engine):
    result = ModelRefitPipeline()._run_sync()
    assert (result.status, result.records_processed) == (ApiStatus.SUCCESS, 1)
    [(path, body)] = engine.asked
    assert path == "/v1/refit" and body["seasons"] == ["2024-25", "2025-26"]
    assert body["weights"]["pts"] == 1.0 and body["preseason"]["curve"]
    [row] = ModelVersion.select()
    assert (row.base, row.held_to, row.weights, row.nights, row.passes) == (FILE, FILE, WEIGHTS, 330, True)
    assert row.adopted_at is None and row.pipeline_run_id is not None
    assert _in_force() is None


def test_a_run_nobody_pressed_makes_none_when_one_was_made_while_it_waited(engine):
    ModelScore.delete().execute()
    for _ in range(2):
        assert ModelRefitPipeline()._run_sync(options=UNASKED).status == ApiStatus.SUCCESS
    assert ModelVersion.select().count() == 1
    assert ModelRefitPipeline()._run_sync().status == ApiStatus.SUCCESS     # the button always makes one
    assert ModelVersion.select().count() == 2


def test_an_engine_with_no_refit_to_give_fails_the_run_and_stores_nothing(engine):
    engine.down = "features_http_409"
    result = ModelRefitPipeline()._run_sync()
    assert result.status == ApiStatus.ERROR and "features_http_409" in result.error
    assert ModelVersion.select().count() == 0


def test_without_the_table_a_run_fails_and_there_are_no_versions(engine):
    with without("nba.model_versions"):
        assert ModelRefitPipeline()._run_sync().status == ApiStatus.ERROR
        assert model_versions.listing(FILE).versions == []
        with pytest.raises(NoSuchVersion):
            model_versions.adopt(1, FILE)


def test_the_page_has_each_version_as_it_did(engine):
    first = _stored()
    second = _stored(held_to=f"{FILE}+fit-{first}", verdict="mixed", passes=False)
    page = model_versions.listing(FILE)
    assert (page.file, page.in_force, [v.id for v in page.versions]) == (FILE, None, [second, first])
    newest, oldest = page.versions
    assert (newest.held_to, newest.passes, newest.verdict) == (first, False, "mixed")
    assert (oldest.held_to, oldest.of_this_file, oldest.in_force) == (None, True, False)
    [mark] = oldest.board
    assert (mark.when, mark.figure, mark.without, mark.with_it, mark.better) == ("tonight", "points", 12.33, 12.32, 8)
    assert (oldest.groups[0].key, oldest.moved[0].name, oldest.moved[0].now) == ("22_under", "minutes.half_life", 5.0)
    # a build with another file: nothing stored is a refit of it
    assert not any(v.of_this_file for v in model_versions.listing("live-2027-01-02").versions)


def test_the_version_adopted_last_is_in_force_until_it_is_dropped(engine):
    first, second = _stored(), _stored()
    model_versions.adopt(second, FILE)
    model_versions.adopt(first, FILE)                       # an earlier fit, adopted later
    page = model_versions.listing(FILE)
    assert (page.in_force, page.before) == (first, second)
    assert ModelVersion.get_by_id(first).adopted_by == "dashboard"
    with pytest.raises(NotNow, match="in force already"):
        model_versions.adopt(first, FILE)

    with pytest.raises(NotNow, match="not the one in force"):
        model_versions.drop(second, FILE)
    assert model_versions.drop(first, FILE) == second and _in_force() == second
    assert model_versions.drop(second, FILE) is None and _in_force() is None
    # one that was dropped can come back
    model_versions.adopt(first, FILE)
    assert _in_force() == first and ModelVersion.get_by_id(first).dropped_at is None
    # and an engine with another file prices from none of them
    assert model_versions.listing("live-2027-01-02").in_force is None


def test_one_that_did_not_pass_or_is_of_an_older_file_is_not_adopted(engine):
    worse, older = _stored(passes=False, verdict="same"), _stored(base="live-2026-11-15")
    with pytest.raises(NotNow, match="no better"):
        model_versions.adopt(worse, FILE)
    with pytest.raises(NotNow, match="older file"):
        model_versions.adopt(older, FILE)
    with pytest.raises(NoSuchVersion):
        model_versions.adopt(999, FILE)
    assert _in_force() is None


def test_the_file_is_the_engine_s_to_say(engine):
    assert model_versions.engine_file(engine) == FILE
    engine.down = "features_timeout"
    with pytest.raises(model_versions.EngineSilent, match="features_timeout"):
        model_versions.engine_file(engine)
