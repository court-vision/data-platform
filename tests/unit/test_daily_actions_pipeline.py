"""
`pipelines.daily_actions` (the Daily actions row's Act level): which teams are at Act,
one `run_daily_actions` call per team before the first tip, then a branch per outcome,
plus the backend client's parse. What the alert says is cv-core's to test.

The Peewee models are bound to an in-memory SQLite database (schema stripped), so the
team selection, the dedup query and the `_upsert_log` retry path run against the real
unique index on (user, team_id, notification_type, notification_date). The backend
client is a fake, and so is the notification service behind its client.
"""

import json
from datetime import date, datetime, time, timedelta

import pytest
import pytz
import requests
import responses
from freezegun import freeze_time
from peewee import SqliteDatabase

from cv_core.db.models.leagues import League
from cv_core.db.models.notifications import NotificationLog, NotificationPreference, NotificationTeamPreference
from cv_core.db.models.provider_connections import ProviderConnection
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User
from pipelines import daily_actions as module
from pipelines.context import PipelineContext
from pipelines.daily_actions import DailyActionsPipeline
from services.clients.backend_client import BackendClient, DailyActionsRun
from services.clients.service_client import CONNECT_TIMEOUT_SECONDS
from tests.backend_fakes import envelope
from tests.notifier_fakes import FakeNotifier

MODELS = [User, ProviderConnection, League, Team, NotificationPreference, NotificationLog, NotificationTeamPreference]

TODAY = date(2026, 11, 24)
FIRST_GAME = time(19, 30)
IR_MOVE = {"player_id": 4, "name": "Hurt Guard", "from_slot_id": 12, "from_slot": "BE", "to_slot_id": 13,
           "to_slot": "IR", "role": "shift", "note": "OUT"}
ADD = {"player": {"player_id": 90, "nba_player_id": 901, "name": "Free Agent", "team": "LAL", "injury_status": None,
                  "lineup_slot_id": None, "lineup_slot": None, "avg_points": 25.0},
       "detail": "Open roster seat · Free Agent plays tonight vs BOS · 7:30 PM · 25.0 avg", "verified": True,
       "audit_id": 201}


def run(outcome, *, reason=None, ir_moves=None, adds=None, held=None, error=None):
    return DailyActionsRun(outcome=outcome, reason=reason, ir_moves=[IR_MOVE] if ir_moves is None else ir_moves,
                           adds=[ADD] if adds is None else adds, held=held, open_spots=0,
                           first_game_time_et="19:30", error=error)


class FakeBackendClient:
    def __init__(self, *runs, enabled=True):
        self.responses = list(runs)
        self.calls = []
        self.enabled = enabled
        self.base_url = "http://api.railway.internal:8080" if enabled else None

    def run_daily_actions(self, **kwargs):
        self.calls.append(kwargs)
        return self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]


@pytest.fixture
def sqlite_models():
    saved = {model: model._meta.schema for model in MODELS}
    for model in MODELS:
        model._meta.schema = None
    db = SqliteDatabase(":memory:")
    try:
        with db.bind_ctx(MODELS):
            # SQLite has no index for a league's JSON columns, so its table is made without any
            League._schema.create_table()
            db.create_tables([model for model in MODELS if model is not League])
            yield db
    finally:
        for model, schema in saved.items():
            model._meta.schema = schema


@pytest.fixture
def pipeline(sqlite_models, monkeypatch):
    monkeypatch.setattr(module.time_mod, "sleep", lambda _s: None)
    p = DailyActionsPipeline()
    p.backend_client = FakeBackendClient(run("noop", ir_moves=[], adds=[]))
    p.notifier = FakeNotifier()
    return p


def make_user(email="fan@example.com", **prefs):
    user = User.create(email=email)
    pref = NotificationPreference.create(user=user.user_id, **prefs) if prefs else None
    return user, pref


def make_team(user, provider="espn", name="Test Team"):
    return Team.create(user_id=user.user_id, team_identifier=name,
                       league_info=json.dumps({"provider": provider, "league_id": 1, "team_name": name}))


def logs(team):
    return list(NotificationLog.select().where(NotificationLog.team_id == team.team_id))


def at_act(pipeline):
    return [(u.user_id, t.team_id) for u, t in pipeline._teams_at_act()]


# ---- which teams -------------------------------------------------------------------


@pytest.mark.unit
def test_a_team_is_at_act_by_its_own_level_else_its_accounts(pipeline):
    user, _ = make_user(daily_actions_level="act")
    first, second, third = make_team(user, name="A"), make_team(user, name="B"), make_team(user, name="C")
    NotificationTeamPreference.create(user=user.user_id, team_id=second.team_id, daily_actions_level="off")
    NotificationTeamPreference.create(user=user.user_id, team_id=third.team_id)

    other, _ = make_user(email="other@example.com", lineup_alerts_enabled=False)    # account off, lineup email off
    own = make_team(other, name="D")
    make_team(other, name="E")
    NotificationTeamPreference.create(user=other.user_id, team_id=own.team_id, daily_actions_level="act")

    assert at_act(pipeline) == [(user.user_id, first.team_id), (user.user_id, third.team_id), (other.user_id, own.team_id)]


@pytest.mark.unit
def test_nobody_at_act_asks_nothing(pipeline):
    user, _ = make_user()
    make_team(user)
    assert pipeline._teams_at_act() == []


# ---- the day's gate ----------------------------------------------------------------


def execute_at(pipeline, monkeypatch, et_clock, first_game=FIRST_GAME, date_override=None):
    monkeypatch.setattr(module.Game, "get_earliest_game_time_on_date", staticmethod(lambda d: first_game))
    at = pytz.timezone("US/Eastern").localize(datetime.combine(TODAY, et_clock))
    ctx = PipelineContext("daily_actions", date_override=date_override)
    with freeze_time(at):
        pipeline.execute(ctx)
    return ctx


@pytest.mark.unit
def test_before_the_first_tip_every_team_at_act_is_asked(pipeline, monkeypatch):
    user, _ = make_user(daily_actions_level="act")
    team = make_team(user)
    execute_at(pipeline, monkeypatch, time(17, 30))
    assert pipeline.backend_client.calls == [dict(team_id=team.team_id, user_id=user.user_id, nba_date=TODAY,
                                                  correlation_id=None)]


@pytest.mark.unit
@pytest.mark.parametrize("clock, first_game", [(time(19, 30), FIRST_GAME), (time(17, 30), None)])
def test_after_the_tip_or_without_games_nothing_is_asked(pipeline, monkeypatch, clock, first_game):
    user, _ = make_user(daily_actions_level="act")
    make_team(user)
    execute_at(pipeline, monkeypatch, clock, first_game)
    assert pipeline.backend_client.calls == []


@pytest.mark.unit
def test_a_backfill_for_another_day_is_not_asked_but_one_for_today_is(pipeline, monkeypatch):
    """A pre-game ?date= backfill runs every pre-game pipeline; the moves are today's ESPN writes."""
    user, _ = make_user(daily_actions_level="act")
    make_team(user)
    execute_at(pipeline, monkeypatch, time(17, 30), date_override=TODAY - timedelta(days=3))
    assert pipeline.backend_client.calls == []
    execute_at(pipeline, monkeypatch, time(17, 30), date_override=TODAY)
    assert len(pipeline.backend_client.calls) == 1


# ---- outcome branches --------------------------------------------------------------


def process(pipeline, user, team):
    ctx = PipelineContext("daily_actions")
    pipeline._process_team(ctx, user, team, TODAY)
    return ctx


@pytest.mark.unit
def test_applied_emails_what_was_made_and_settles_the_day(pipeline):
    user, _ = make_user(daily_actions_level="act")
    team = make_team(user)
    pipeline.backend_client = FakeBackendClient(run("applied", held="An open spot stays open: adds used"))

    ctx = process(pipeline, user, team)

    (sent,) = pipeline.notifier.sent
    assert (sent["user_id"], sent["team_id"], sent["kind"], sent["by"]) == (user.user_id, team.team_id, "daily_actions", "pick")
    assert sent["key"] == f"data-platform/daily-actions/{team.team_id}/{TODAY}"
    assert sent["title"] == "Court Vision moved Hurt Guard to IR and picked up Free Agent for Test Team"
    (row,) = logs(team)
    assert (row.notification_type, row.status) == ("daily_actions", "sent")
    data = json.loads(row.alert_data)
    assert (data["outcome"], data["held"], len(data["adds"])) == ("applied", "An open spot stays open: adds used", 1)
    assert ctx.records_processed == 1

    process(pipeline, user, team)                    # settled: the next tick asks nothing
    assert len(pipeline.backend_client.calls) == 1


@pytest.mark.unit
def test_a_bounced_email_still_settles_the_day(pipeline):
    user, _ = make_user(daily_actions_level="act")
    team = make_team(user)
    pipeline.backend_client = FakeBackendClient(run("applied"))
    pipeline.notifier = FakeNotifier(succeed=False)
    process(pipeline, user, team)
    (row,) = logs(team)
    assert (row.status, row.error_message, row.sent_at) == ("skipped", "resend down", None)


@pytest.mark.unit
def test_daily_actions_picked_off_still_settle_the_day_unsent(pipeline):
    user, _ = make_user(daily_actions_level="act")
    team = make_team(user)
    pipeline.backend_client = FakeBackendClient(run("applied"))
    pipeline.notifier = FakeNotifier(muted=True)
    process(pipeline, user, team)
    process(pipeline, user, team)                    # settled: the moves aren't asked for again
    (row,) = logs(team)
    assert (row.status, row.sent_at, row.error_message) == ("skipped", None, None)
    assert len(pipeline.backend_client.calls) == 1


@pytest.mark.unit
@pytest.mark.parametrize("outcome, reason", [("noop", None), ("skipped", "at_ai")])
def test_nothing_made_settles_the_day_without_an_email(pipeline, outcome, reason):
    user, _ = make_user(daily_actions_level="act")
    team = make_team(user)
    pipeline.backend_client = FakeBackendClient(run(outcome, reason=reason, ir_moves=[], adds=[]))
    ctx = process(pipeline, user, team)
    assert pipeline.notifier.sent == []
    (row,) = logs(team)
    assert row.status == "skipped" and ctx.records_skipped == 1


@pytest.mark.unit
def test_a_failure_is_retried_next_tick_and_updates_the_same_row(pipeline):
    user, _ = make_user(daily_actions_level="act")
    team = make_team(user)
    pipeline.backend_client = FakeBackendClient(DailyActionsRun.unavailable("timeout"), run("applied"))

    ctx = process(pipeline, user, team)
    (row,) = logs(team)
    assert row.status == "failed" and ctx.failure_reasons == {"backend_unavailable": 1}

    process(pipeline, user, team)
    (row,) = logs(team)
    assert row.status == "sent" and len(pipeline.backend_client.calls) == 2


@pytest.mark.unit
def test_a_yahoo_team_is_not_asked(pipeline):
    user, _ = make_user(daily_actions_level="act")
    team = make_team(user, provider="yahoo")
    process(pipeline, user, team)
    assert pipeline.backend_client.calls == [] and logs(team) == []


# ---- the backend client ------------------------------------------------------------


RUN_URL = "http://api/v1/internal/jobs/daily-actions/run"


@pytest.mark.unit
@responses.activate
def test_the_client_posts_one_team_and_reads_its_answer():
    responses.post(RUN_URL, status=200, json=envelope({
        "outcome": "applied", "reason": None, "ir_moves": [IR_MOVE], "adds": [ADD], "held": None, "open_spots": 1,
        "nba_date": "2026-11-24", "first_game_time_et": "19:30", "team_name": "Test Team"}))
    client = BackendClient("http://api", "tok", 45.0, pickups_timeout_seconds=120.0)

    out = client.run_daily_actions(team_id=22, user_id=7, nba_date=TODAY)

    request = responses.calls[0].request
    assert json.loads(request.body) == {"team_id": 22, "user_id": 7, "nba_date": "2026-11-24"}
    assert request.req_kwargs["timeout"] == (CONNECT_TIMEOUT_SECONDS, 120.0)
    assert (out.outcome, out.ir_moves, out.adds, out.open_spots) == ("applied", [IR_MOVE], [ADD], 1)
    assert out.as_dict()["first_game_time_et"] == "19:30"           # the email says it


@pytest.mark.unit
@pytest.mark.parametrize("status, payload, outcome, reason", [
    (200, {"data": {"outcome": "planned"}}, "unavailable", "malformed_response"),
    (404, {"error_code": "TEAM_NOT_FOUND", "message": "Team not found"}, "skipped", "team_not_found"),
    (401, {"detail": "bad token"}, "unavailable", "unauthorized"),
    (502, {"message": "bad gateway"}, "unavailable", "http_502"),
])
@responses.activate
def test_the_client_maps_what_isnt_an_answer(status, payload, outcome, reason):
    responses.post(RUN_URL, status=status, json=payload)
    out = BackendClient("http://api", "tok", 45.0).run_daily_actions(team_id=22, user_id=7, nba_date=TODAY)
    assert (out.outcome, out.reason) == (outcome, reason)


@pytest.mark.unit
@responses.activate
def test_the_client_never_raises_on_a_timeout():
    responses.post(RUN_URL, body=requests.Timeout("read timed out"))
    out = BackendClient("http://api", "tok", 45.0).run_daily_actions(team_id=22, user_id=7, nba_date=TODAY)
    assert (out.outcome, out.reason) == ("unavailable", "timeout")


# ---- teams named by the pre-game job (their own time came) -------------------------------


@pytest.mark.unit
def test_only_the_named_teams_at_act_are_asked(pipeline, monkeypatch):
    user, _ = make_user(daily_actions_level="act")
    first, second = make_team(user, name="A"), make_team(user, name="B")
    monkeypatch.setattr(module.Game, "get_earliest_game_time_on_date", staticmethod(lambda d: FIRST_GAME))
    at = pytz.timezone("US/Eastern").localize(datetime.combine(TODAY, time(17, 30)))
    with freeze_time(at):
        pipeline.execute(PipelineContext("daily_actions", options={"team_ids": [second.team_id]}))
    assert [c["team_id"] for c in pipeline.backend_client.calls] == [second.team_id]
    assert logs(first) == []


@pytest.mark.unit
def test_a_named_team_after_the_first_tip_is_not_asked(pipeline, monkeypatch):
    user, _ = make_user(daily_actions_level="act")
    team = make_team(user)
    monkeypatch.setattr(module.Game, "get_earliest_game_time_on_date", staticmethod(lambda d: FIRST_GAME))
    at = pytz.timezone("US/Eastern").localize(datetime.combine(TODAY, time(19, 30)))
    with freeze_time(at):
        pipeline.execute(PipelineContext("daily_actions", options={"team_ids": [team.team_id]}))
    assert pipeline.backend_client.calls == []
