"""
How a refit starts and goes live without anyone (services/model_tuning.py, pipelines/model_trial.py),
against Postgres: when one is due, which nights it is tried on, and what each end of a trial does. The
engine is a stand-in; how it holds a refit to the live numbers is tested in the features repository.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import psycopg2
import pytest

from cv_core.db.models.pipeline_run import PipelineRun
from core.locks import NAMESPACE, lock_key
from core.settings import settings
from db.base import db
from db.models.nba import ModelScore, ModelVersion, MorningInputs
from pipelines import model_trial
from pipelines.model_trial import ModelTrialPipeline
from schemas.common import ApiStatus
from services import model_tuning, model_versions
from services.model_tuning import REFIT, TRIAL
from services.model_versions import NotNow
from tests.features_fakes import StandIn
from tests.integration.test_model_versions import FILE, refit

pytestmark = pytest.mark.integration

SEASON = "2026-27"
MADE = datetime(2026, 12, 26, 8, 30, tzinfo=timezone.utc)       # 3:30 AM ET, on the games through Dec 25
SINCE = MADE + timedelta(days=60)                               # a morning with no run in it yet
MARK = {"when": "tonight", "figure": "points", "base": 12.1, "idea": 12.0, "gain": 0.008, "noise": 0.002,
        "better": 1, "worse": 0, "seasons": 1, "reads": "better"}


class Engine(StandIn):
    outcome = "running"

    def answer(self, route, body):
        if route.path == "/v1/refit/trial":
            return {"version": f"{FILE}+fit-{body['version']}", "held_to": FILE, "nights": body["nights"], "takes": 7,
                    "lines": 200 * len(body["nights"]), "board": [MARK], "outcome": self.outcome}
        return {"model": FILE, "ideas": [], "earlier": []}


@pytest.fixture(autouse=True)
def engine(clean_integration_tables, monkeypatch):
    db.create_tables([ModelVersion, ModelScore, MorningInputs], safe=True)
    kept = (ModelScore, MorningInputs, PipelineRun)
    for model in kept:
        model.delete().execute()
    stand_in = Engine()
    stand_in.wrong, stand_in.told = [], []
    monkeypatch.setattr(model_trial, "engine_client_from_settings", lambda: stand_in)
    monkeypatch.setattr(model_versions, "engine_client_from_settings", lambda: stand_in)
    monkeypatch.setattr(model_tuning, "findings", lambda nights: stand_in.wrong)
    monkeypatch.setattr(model_tuning, "stored_nights", lambda season: [])
    for module in (model_tuning, model_trial):
        monkeypatch.setattr(module.settings, "nba_season", SEASON)

    class Alerts:
        def notify(self, event):
            stand_in.told.append(event)

    monkeypatch.setattr(model_trial, "get_alert_service", Alerts)
    yield stand_in
    db.drop_tables([ModelVersion])
    for model in kept:
        model.delete().execute()


def _version(**over) -> int:
    return ModelVersion.create(**{**refit(), "created_at": MADE, **over}).id


def _nights(first: date, count: int, saved: bool = True, finished: tuple[str, ...] = ()) -> None:
    for day in (first + timedelta(days=n) for n in range(count)):
        ModelScore.replace_night(day, 0, season=SEASON, version=FILE, players=500, played=300, score={}, nights=None)
        if saved:
            MorningInputs.create(season=SEASON, as_of_date=day, notes="analyst", inputs={"finished": [*finished]})


def _run():
    return ModelTrialPipeline()._run_sync()


def test_a_file_nobody_fitted_is_fitted_at_once(engine):
    assert model_tuning.next_run(SINCE) == REFIT
    _version(base="live-2026-11-15")                            # one of an older file does not count
    assert model_tuning.next_run(SINCE) == REFIT


def test_a_refit_comes_four_weeks_after_the_last_or_two_when_something_has_been_wrong(engine):
    _version(passes=False, verdict="same")
    _nights(date(2026, 12, 20), 6)                              # it has seen these
    _nights(date(2026, 12, 26), 13)
    engine.wrong = ["points_high"]
    assert model_tuning.next_run(SINCE) is None
    _nights(date(2027, 1, 8), 1)
    assert model_tuning.next_run(SINCE) == REFIT
    engine.wrong = []
    assert model_tuning.next_run(SINCE) is None
    _nights(date(2027, 1, 9), 14)
    assert model_tuning.next_run(SINCE) == REFIT


def test_one_run_a_morning_and_none_without_the_engine(engine):
    PipelineRun.start_run(REFIT)
    assert model_tuning.next_run(datetime.now(timezone.utc) - timedelta(minutes=5)) is None
    assert model_tuning.next_run(datetime.now(timezone.utc) + timedelta(minutes=5)) == REFIT
    engine.down = "features_timeout"
    assert model_tuning.next_run(SINCE) is None


def test_one_that_passed_is_tried_on_the_nights_it_did_not_see(engine):
    one = _version()
    _nights(date(2026, 12, 25), 1)
    assert model_tuning.next_run(SINCE) is None                 # on trial, and no night of it is over
    _nights(date(2026, 12, 26), 2)
    _nights(date(2026, 12, 28), 1, saved=False)
    assert model_tuning.next_run(SINCE) == TRIAL
    assert _run().status == ApiStatus.SUCCESS
    path, body = engine.asked[-1]
    assert path == "/v1/refit/trial" and (body["version"], body["season"]) == (one, SEASON)
    assert body["nights"] == ["2026-12-26", "2026-12-27"] and body["weights"]["pts"] == 1.0
    [entry] = model_versions.listing(FILE).versions
    assert entry.on_trial and entry.trial and not entry.in_force and entry.adopted_at is None
    assert (len(entry.trial.nights), entry.trial.takes, entry.trial.outcome) == (2, 7, "running")
    assert entry.trial.board[0].gain == 0.008 and engine.told == []
    # nothing until the next night, however much has been wrong
    engine.wrong = ["points_high"]
    assert model_tuning.next_run(SINCE) is None
    _nights(date(2026, 12, 29), 1)
    assert model_tuning.next_run(SINCE) == TRIAL


def test_a_morning_built_again_after_its_games_is_no_trial(engine):
    _version()
    _nights(date(2026, 12, 26), 1, finished=("0022600450",))
    assert model_tuning.next_run(SINCE) is None                 # its inputs have the night's own box scores
    _nights(date(2026, 12, 27), 1)
    assert _run().status == ApiStatus.SUCCESS
    assert engine.asked[-1][1]["nights"] == ["2026-12-27"]


def test_a_refit_made_in_the_evening_is_not_tried_on_that_night(engine):
    _version(created_at=datetime(2026, 12, 27, 3, 0, tzinfo=timezone.utc))      # 10 PM ET on the 26th
    _nights(date(2026, 12, 26), 2)
    assert _run().status == ApiStatus.SUCCESS
    assert engine.asked[-1][1]["nights"] == ["2026-12-27"]


def test_one_that_held_goes_live_and_the_owner_hears_of_it(engine):
    before = datetime.now(timezone.utc)
    one = _version()
    _nights(date(2026, 12, 26), 7)
    engine.outcome = "held"
    assert (_run().status, model_tuning.went_live(before)) == (ApiStatus.SUCCESS, True)
    row = ModelVersion.get_by_id(one)
    assert (row.adopted_by, model_versions.listing(FILE).in_force) == ("trial", one)
    assert row.adopted_at is not None and row.trial_ended_at is not None and row.dropped_at is None
    [event] = engine.told
    assert (event.key, event.severity) == (f"model_live:{one}", "notice")
    assert "0.11% closer" in event.body and "7 new nights" in event.body and "Dec 26 to Jan 1" in event.body
    assert model_tuning.next_run(SINCE) is None                 # it is live: the next comes in four weeks
    # gone back from: it is not tried or put in force again by itself
    model_versions.drop(one, FILE)
    assert model_versions.on_trial(FILE) is None and model_tuning.next_run(SINCE) is None


def test_one_that_did_harm_never_goes_live(engine):
    before = datetime.now(timezone.utc)
    one = _version()
    _nights(date(2026, 12, 26), 7)
    engine.outcome = "harmed"
    assert _run().status == ApiStatus.SUCCESS
    assert ModelVersion.get_by_id(one).trial_ended_at is not None and not model_tuning.went_live(before)
    assert (model_versions.listing(FILE).in_force, engine.told) == (None, [])
    assert model_versions.on_trial(FILE) is None and model_tuning.next_run(SINCE) is None
    with pytest.raises(NotNow, match="new games"):
        model_versions.adopt(one, FILE)


def test_a_trial_ends_when_other_numbers_come_in_force(engine):
    first, second = _version(), _version()
    model_versions.adopt(first, FILE)                           # by hand, while the second was on trial
    _nights(date(2026, 12, 26), 7)
    assert model_versions.on_trial(FILE) is None and model_tuning.next_run(SINCE) is None
    asked = len(engine.asked)
    assert _run().status == ApiStatus.SUCCESS and [path for path, _ in engine.asked[asked:]] == ["/v1/experiments"]
    trial = {"version": "", "held_to": FILE, "nights": [], "takes": 7, "lines": 0, "board": [], "outcome": "held"}
    assert model_versions.tried(second, FILE, trial) is False   # it changed between the question and the answer
    assert ModelVersion.get_by_id(second).trial is None
    # nor does it take up again when the numbers it was held to come back
    model_versions.drop(first, FILE)
    assert model_versions.listing(FILE).in_force is None and model_versions.on_trial(FILE) is None


def test_going_back_ends_a_trial_too(engine):
    first = _version()
    model_versions.adopt(first, FILE)
    _version(held_to=f"{FILE}+fit-{first}")
    assert model_versions.on_trial(FILE) is not None
    model_versions.drop(first, FILE)
    model_versions.adopt(first, FILE)                           # the numbers it was held to, again
    assert model_versions.on_trial(FILE) is None


def test_a_press_and_the_end_of_a_trial_wait_for_each_other(engine, monkeypatch):
    first, second = _version(), _version()
    rival = psycopg2.connect(settings.database_url)
    rival.autocommit = True
    write, free = model_versions._write, []

    def watched(*args, **values):
        with rival.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_xact_lock(%s, %s)", (NAMESPACE, lock_key(model_versions.WRITE_LOCK)))
            free.append(cur.fetchone()[0])
        write(*args, **values)

    monkeypatch.setattr(model_versions, "_write", watched)
    trial = {"version": "", "held_to": FILE, "nights": [], "takes": 7, "lines": 0, "board": [], "outcome": "held"}
    try:
        assert model_versions.tried(second, FILE, trial)
        model_versions.adopt(first, FILE)
        model_versions.drop(first, FILE)
    finally:
        rival.close()
    assert free == [False] * 4      # the trial and its adoption, the press on Adopt, the press on Go back


def test_an_engine_that_does_not_answer_fails_the_run_and_leaves_the_trial(engine):
    one = _version()
    _nights(date(2026, 12, 26), 2)
    ask, engine.answer = engine.answer, lambda route, body: (
        ask(route, body) if route.path != "/v1/refit/trial" else {**ask(route, body), "nights": ["2026-12-25"]})
    result = _run()
    assert result.status == ApiStatus.ERROR and "features_wrong_night" in result.error
    assert ModelVersion.get_by_id(one).trial is None
