"""
`services.pre_game_schedule`: each team's pre-game times (the indirect-triggers sweep's second chunk).

The windows (daily actions from 150 min before the first tip to the tip, the lineup alert from the
team's own minutes to 15 min before it) and what one look at a team decides: run now, the next
window, a retry after a failed run, the next game day, or nothing. Then the loaders against the
real unique index on usr.notification_log, on an in-memory SQLite database (schema stripped).
"""

import json
from datetime import date, datetime, time, timedelta

import pytest
import pytz
from peewee import SqliteDatabase

from cv_core.db.models.leagues import League
from cv_core.db.models.notifications import NotificationLog, NotificationPreference, NotificationTeamPreference
from cv_core.db.models.provider_connections import ProviderConnection
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User
from services import pre_game_schedule as schedule
from services.pre_game_schedule import DAILY_ACTIONS, LINEUP_ALERTS, TeamLook, TeamPreGame, look_at_team, windows

ET = pytz.timezone("US/Eastern")
UTC = pytz.utc

DAY = date(2026, 12, 14)          # a Monday
NEXT = date(2026, 12, 15)
TIP = time(19, 0)                 # 7 PM ET first tip
DAYS = [(DAY, TIP), (NEXT, time(19, 30))]


def et(day, hh, mm=0, ss=0):
    return ET.localize(datetime(day.year, day.month, day.day, hh, mm, ss))


def team(daily_actions=True, lineup_alerts=True, minutes=90):
    return TeamPreGame(team_id=7, user_id=3, daily_actions=daily_actions, lineup_alerts=lineup_alerts,
                       alert_minutes_before=minutes)


# ---- windows ------------------------------------------------------------------------------------


@pytest.mark.unit
def test_daily_actions_run_from_the_window_to_the_tip_and_the_alert_from_its_minutes():
    w = windows(team(), DAY, TIP)
    assert (w[DAILY_ACTIONS].opens, w[DAILY_ACTIONS].closes) == (et(DAY, 16, 30), et(DAY, 19))
    assert (w[LINEUP_ALERTS].opens, w[LINEUP_ALERTS].closes) == (et(DAY, 17, 30), et(DAY, 18, 45))


@pytest.mark.unit
def test_an_alert_opens_150_minutes_before_at_most_and_needs_15_minutes_to_exist():
    assert windows(team(minutes=240), DAY, TIP)[LINEUP_ALERTS].opens == et(DAY, 16, 30)
    assert LINEUP_ALERTS not in windows(team(minutes=10), DAY, TIP)
    assert windows(team(minutes=15), DAY, TIP)[LINEUP_ALERTS].opens == et(DAY, 18, 45)


@pytest.mark.unit
def test_only_what_is_switched_on_has_a_window():
    assert set(windows(team(daily_actions=False), DAY, TIP)) == {LINEUP_ALERTS}
    assert set(windows(team(lineup_alerts=False), DAY, TIP)) == {DAILY_ACTIONS}
    assert windows(team(False, False), DAY, TIP) == {}


# ---- one look -----------------------------------------------------------------------------------


@pytest.mark.unit
def test_before_any_window_the_team_is_due_when_daily_actions_open():
    look = look_at_team(team(), et(DAY, 9), DAYS, set())
    assert look == TeamLook(7, next_at=et(DAY, 16, 30).astimezone(UTC), day=DAY)


@pytest.mark.unit
def test_at_the_window_daily_actions_run_and_the_alert_waits_for_its_own_time():
    assert look_at_team(team(), et(DAY, 16, 30, 1), DAYS, set()) == TeamLook(7, run=(DAILY_ACTIONS,), day=DAY)
    # Settled by the run: the next time is the alert's
    after = look_at_team(team(), et(DAY, 16, 30, 20), DAYS, {(DAILY_ACTIONS, DAY)}, frozenset({DAILY_ACTIONS}))
    assert after.next_at == et(DAY, 17, 30).astimezone(UTC) and not after.run


@pytest.mark.unit
def test_a_failed_run_is_due_again_15_minutes_on_or_at_the_alert_if_sooner():
    now = et(DAY, 16, 30, 20)
    after = look_at_team(team(), now, DAYS, set(), frozenset({DAILY_ACTIONS}))
    assert after.next_at == (now + timedelta(minutes=15)).astimezone(UTC)
    after = look_at_team(team(minutes=145), now, DAYS, set(), frozenset({DAILY_ACTIONS}))
    assert after.next_at == et(DAY, 16, 35).astimezone(UTC)


@pytest.mark.unit
def test_when_both_are_due_daily_actions_go_first():
    look = look_at_team(team(minutes=150), et(DAY, 16, 30, 1), DAYS, set())
    assert look.run == (DAILY_ACTIONS, LINEUP_ALERTS)


@pytest.mark.unit
def test_a_window_that_opened_during_a_run_is_due_at_once():
    now = et(DAY, 17, 30, 3)
    after = look_at_team(team(), now, DAYS, set(), frozenset({DAILY_ACTIONS}))
    assert after.next_at == now.astimezone(UTC)


@pytest.mark.unit
def test_a_failure_too_close_to_the_close_waits_for_the_next_game_day():
    now = et(DAY, 18, 40)            # the alert closes 18:45; 18:55 would be past it
    after = look_at_team(team(daily_actions=False), now, DAYS, set(), frozenset({LINEUP_ALERTS}))
    assert after == TeamLook(7, next_at=et(NEXT, 18).astimezone(UTC), day=NEXT)


@pytest.mark.unit
def test_a_settled_day_looks_to_the_next_game_day():
    settled = {(DAILY_ACTIONS, DAY), (LINEUP_ALERTS, DAY)}
    look = look_at_team(team(), et(DAY, 18), DAYS, settled)
    assert look == TeamLook(7, next_at=et(NEXT, 17).astimezone(UTC), day=NEXT)


@pytest.mark.unit
def test_a_look_after_the_windows_closed_runs_nothing_late():
    # gofer was down: the alert's time passed and daily actions closed at the tip
    look = look_at_team(team(), et(DAY, 19, 5), DAYS, set())
    assert look == TeamLook(7, next_at=et(NEXT, 17).astimezone(UTC), day=NEXT)


@pytest.mark.unit
def test_a_window_a_few_seconds_off_counts_as_open():
    # the due event came a second after its time by the database's clock; this one runs 3 s behind
    look = look_at_team(team(), et(DAY, 16, 29, 58), DAYS, set())
    assert look.run == (DAILY_ACTIONS,)


@pytest.mark.unit
def test_an_automation_held_back_waits_for_its_time_and_the_other_runs():
    held = {DAILY_ACTIONS: et(DAY, 17, 45)}
    look = look_at_team(team(), et(DAY, 17, 30), DAYS, set(), held=held)
    assert look.run == (LINEUP_ALERTS,)
    look = look_at_team(team(), et(DAY, 17, 35), DAYS, {(LINEUP_ALERTS, DAY)}, held=held)
    assert not look.run and look.next_at == et(DAY, 17, 45)
    assert look_at_team(team(), et(DAY, 17, 45), DAYS, {(LINEUP_ALERTS, DAY)}, held=held).run == (DAILY_ACTIONS,)
    # Held past its window, it is the next day's
    late = look_at_team(team(lineup_alerts=False), et(DAY, 18, 50), DAYS, set(), held={DAILY_ACTIONS: et(DAY, 19, 5)})
    assert late.next_at == et(NEXT, 17)


@pytest.mark.unit
def test_nothing_switched_on_or_no_games_ahead_is_due_never():
    assert look_at_team(team(False, False), et(DAY, 9), DAYS, set()) == TeamLook(7)
    assert look_at_team(team(), et(DAY, 9), [], set()) == TeamLook(7)


@pytest.mark.unit
def test_a_day_light_saving_day_keeps_eastern_times():
    spring = date(2027, 3, 14)       # clocks go forward at 2 AM
    look = look_at_team(team(), ET.localize(datetime(2027, 3, 14, 9)), [(spring, TIP)], set())
    assert look.next_at == ET.localize(datetime(2027, 3, 14, 16, 30)).astimezone(UTC)
    assert look.next_at.hour == 20   # EDT: UTC-4


# ---- the tables ---------------------------------------------------------------------------------

MODELS = [User, ProviderConnection, League, Team, NotificationPreference, NotificationLog, NotificationTeamPreference]


@pytest.fixture
def tables():
    saved = {model: model._meta.schema for model in MODELS}
    for model in MODELS:
        model._meta.schema = None
    db = SqliteDatabase(":memory:")
    try:
        with db.bind_ctx(MODELS):
            # A team only names its league here, and SQLite has no index for that table's JSON columns
            db.create_tables([model for model in MODELS if model is not League])
            yield db
    finally:
        for model, schema in saved.items():
            model._meta.schema = schema


def make_team(user, provider="espn", name="Wemby's Team"):
    return Team.create(user_id=user.user_id, team_identifier=name,
                       league_info=json.dumps({"provider": provider, "league_id": 1, "team_name": name}))


@pytest.mark.unit
def test_a_team_takes_its_own_values_else_its_accounts(tables):
    user = User.create(email="fan@example.com")
    NotificationPreference.create(user=user.user_id, lineup_alerts_enabled=True, alert_minutes_before=60,
                                  daily_actions_level="off")
    inherits, own, off, yahoo = (make_team(user, name=n) for n in ("A", "B", "C", "D"))
    yahoo.league_info = json.dumps({"provider": "yahoo"})
    yahoo.save()
    NotificationTeamPreference.create(user=user.user_id, team_id=own.team_id, alert_minutes_before=120,
                                      daily_actions_level="act")
    NotificationTeamPreference.create(user=user.user_id, team_id=off.team_id, lineup_alerts_enabled=False)

    nobody = User.create(email="quiet@example.com")      # no account row: everything off
    quiet = make_team(nobody, name="E")

    loaded = schedule.load_teams()
    assert loaded == {
        inherits.team_id: TeamPreGame(inherits.team_id, user.user_id, False, True, 60),
        own.team_id: TeamPreGame(own.team_id, user.user_id, True, True, 120),
    }
    assert schedule.load_teams([off.team_id, quiet.team_id, yahoo.team_id, 999]) == {}


@pytest.mark.unit
def test_a_day_is_settled_by_a_sent_or_skipped_row_of_the_automations_types(tables):
    user = User.create(email="fan@example.com")
    t = make_team(user)

    def log(kind, status, day=DAY):
        NotificationLog.create(user=user.user_id, team_id=t.team_id, notification_type=kind,
                               notification_date=day, status=status)

    log("daily_actions", "failed")
    log("auto_lineup", "sent")
    log("lineup_alert", "skipped", day=NEXT)
    log("late_scratch", "sent")
    assert schedule.settled_days([t.team_id], [DAY, NEXT]) == {
        t.team_id: {(LINEUP_ALERTS, DAY), (LINEUP_ALERTS, NEXT)},
    }


@pytest.mark.unit
def test_a_look_names_every_team_asked_for_even_one_switched_off(tables, monkeypatch):
    user = User.create(email="fan@example.com")
    NotificationPreference.create(user=user.user_id, lineup_alerts_enabled=True, alert_minutes_before=90)
    on, off = make_team(user, name="A"), make_team(user, name="B")
    NotificationTeamPreference.create(user=user.user_id, team_id=off.team_id, lineup_alerts_enabled=False)
    monkeypatch.setattr(schedule, "game_days_from", lambda today, count=3: DAYS)

    looks = schedule.look([on.team_id, off.team_id], et(DAY, 9))
    assert looks == [TeamLook(on.team_id, next_at=et(DAY, 17, 30).astimezone(UTC), day=DAY),
                     TeamLook(off.team_id)]
    # Every switched-on team when none are named
    assert [lk.team_id for lk in schedule.look(None, et(DAY, 9))] == [on.team_id]
