"""
Pre-game per team, on due events (the indirect-triggers sweep's second chunk; backend migration 0073).

Two automations run before a game day's first tip, each on its own team:

- daily actions (a team whose Daily actions level is act): from when the pre-game window
  opens, 150 minutes before the first tip, until the tip;
- the lineup alert, or auto-lineup (a team whose lineup alerts are on): from the team's own
  minutes before the first tip (at most 150) until 15 minutes before it.

The calendar's `pre-game` job looks at every such team when the next of them is due
(services/pre_game_flow.py). Until it does, each team holds its next pre-game time on the bus,
`pre_game.due {"teams": [id]}`, and gofer calls the pre-game route then, naming it. A look at a team (`look_at_team`) says
what to run now, or when the team is next due: a window opening, a retry 15 minutes after a
failed run while its window lasts, else the next game day's first window. A team with
neither automation on is due never, until its settings change (the backend's triggers set it
due at once). A day is settled per automation by the team's `usr.notification_log` row for
it (sent or skipped), as the pipelines dedup; a failed row is retried.

`windows` is the one statement of when each automation's window is: the pipelines' own gates
read it too. The pure parts (`windows`, `look_at_team`) take times as aware datetimes; the
loaders below them read the tables (blocking: call through `run_in_db_thread`).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Iterable, Mapping, Optional

import pytz

from core.settings import settings

EASTERN = pytz.timezone("US/Eastern")

PRE_GAME_DUE = "pre_game.due"

DAILY_ACTIONS = "daily_actions"
LINEUP_ALERTS = "lineup_alerts"
# The order they run in on a team: a pickup is on the roster before auto-lineup fills the slots.
AUTOMATIONS = (DAILY_ACTIONS, LINEUP_ALERTS)

# A failed run (the backend, ESPN or the email unreachable) is tried again this much later,
# while its window lasts. The 15-minute tick did the same.
RETRY_AFTER_FAILURE = timedelta(minutes=15)
# A window this close to opening counts as open: gofer sends a due event a second
# after its time by the database's clock, and this one may run a little behind it.
CLOCK_SLACK = timedelta(seconds=5)
# Lineup alerts stop this long before the first tip.
ALERT_LAST_CALL = timedelta(minutes=15)
# How many game days a look reads ahead: today's (when it has games) and the next ones. A
# team's windows on a day it has not reached are all ahead, so the second is enough; the
# third covers a day whose windows a by-hand run already settled.
DAYS_AHEAD = 3

# What each automation's day is settled by: the pipeline's notification_log types and the
# statuses that mean done for the day (anything else, `failed`, is retried).
LOG_TYPES = {DAILY_ACTIONS: ("daily_actions",), LINEUP_ALERTS: ("lineup_alert", "auto_lineup")}
SETTLED_STATUSES = ("sent", "skipped")

# The account's alert minutes when it has no row (NotificationPreference's default).
DEFAULT_ALERT_MINUTES = 90


@dataclass(frozen=True)
class TeamPreGame:
    """A team's pre-game settings: its own value where it has one, else its account's."""

    team_id: int
    user_id: int
    daily_actions: bool          # Daily actions level act
    lineup_alerts: bool          # lineup alerts on (auto-lineup is part of them)
    alert_minutes_before: int

    @property
    def switched_on(self) -> bool:
        return self.daily_actions or self.lineup_alerts


@dataclass(frozen=True)
class Window:
    """When an automation may run on a game day, both ends included, aware ET."""

    opens: datetime
    closes: datetime


@dataclass(frozen=True)
class TeamLook:
    """One look at one team: what to run now, else when it is next due (None: not at all)."""

    team_id: int
    run: tuple[str, ...] = ()
    next_at: Optional[datetime] = None
    day: Optional[date] = None   # the game day `run` or `next_at` is for


def windows(team: TeamPreGame, day: date, first_tip: time) -> dict[str, Window]:
    """Each switched-on automation's window on `day`, whose first tip is `first_tip` (ET)."""
    tip = EASTERN.localize(datetime.combine(day, first_tip))
    out: dict[str, Window] = {}
    if team.daily_actions:
        # A move after the first tip is the next day's business on ESPN.
        out[DAILY_ACTIONS] = Window(tip - timedelta(minutes=settings.pre_game_window_minutes), tip)
    if team.lineup_alerts:
        lead = min(team.alert_minutes_before, settings.lineup_alert_window_minutes, settings.pre_game_window_minutes)
        opens, closes = tip - timedelta(minutes=lead), tip - ALERT_LAST_CALL
        if opens <= closes:
            out[LINEUP_ALERTS] = Window(opens, closes)
    return out


def look_at_team(
    team: TeamPreGame,
    now: datetime,
    game_days: Iterable[tuple[date, time]],
    settled: set[tuple[str, date]],
    ran: frozenset[str] = frozenset(),
    held: Mapping[str, datetime] = {},
) -> TeamLook:
    """What is due on `team` at `now` (aware), over `game_days` (each day with games and its first tip, ET).

    An automation whose window is open and whose day is not settled runs now. A look taken
    right after running the team names what it `ran`: one of those still not settled failed,
    and is due again 15 minutes on while its window lasts; one it did not run whose window
    opened meanwhile is due at once. The first game day with anything left decides: its
    automations due now, else its earliest window to open or retry. `settled` holds
    (automation, day) pairs. `held`: automations not to run before a time (the flow's
    own way of a retry: services/pre_game_flow.py).
    """
    for day, first_tip in sorted(game_days):
        run: list[str] = []
        ahead: list[datetime] = []
        for kind, window in windows(team, day, first_tip).items():
            if (kind, day) in settled or now > window.closes:
                continue
            if now + CLOCK_SLACK < window.opens:
                ahead.append(window.opens)
            elif kind in ran:
                if now + RETRY_AFTER_FAILURE <= window.closes:
                    ahead.append(now + RETRY_AFTER_FAILURE)
            elif (until := held.get(kind)) is not None and now + CLOCK_SLACK < until:
                if until <= window.closes:
                    ahead.append(until)
            else:
                run.append(kind)
        if run and not ran:
            return TeamLook(team.team_id, run=tuple(k for k in AUTOMATIONS if k in run), day=day)
        if run:
            ahead.append(now)
        if ahead:
            return TeamLook(team.team_id, next_at=min(ahead).astimezone(pytz.utc), day=day)
    return TeamLook(team.team_id)


# ---- the tables (blocking) ------------------------------------------------------------------


def load_teams(team_ids: Optional[Iterable[int]] = None) -> dict[int, TeamPreGame]:
    """The ESPN teams named (all teams when None) with daily actions at act or lineup alerts on.

    A team named that is gone, not on ESPN, or has neither switched on is left out.
    """
    from cv_core.db.models.notifications import NotificationPreference, NotificationTeamPreference
    from cv_core.db.models.teams import Team

    query = Team.select(Team.team_id, Team.user_id, Team.league_info)
    if team_ids is not None:
        ids = sorted({int(t) for t in team_ids})
        if not ids:
            return {}
        query = query.where(Team.team_id.in_(ids))
    teams = list(query)
    if not teams:
        return {}
    user_ids = sorted({int(t.user_id_id) for t in teams})
    accounts = {
        int(p.user_id): p
        for p in NotificationPreference.select().where(NotificationPreference.user.in_(user_ids))
    }
    overrides = {
        (int(o.user_id), int(o.team_id)): o
        for o in NotificationTeamPreference.select().where(NotificationTeamPreference.user.in_(user_ids))
    }

    out: dict[int, TeamPreGame] = {}
    for team in teams:
        try:
            provider = json.loads(team.league_info).get("provider", "espn")
        except (TypeError, ValueError):
            continue
        if provider != "espn":
            continue
        user_id = int(team.user_id_id)
        account = accounts.get(user_id)
        override = overrides.get((user_id, int(team.team_id)))

        def own(field: str, fallback):
            value = getattr(override, field, None) if override is not None else None
            if value is not None:
                return value
            return getattr(account, field) if account is not None else fallback

        settings_ = TeamPreGame(
            team_id=int(team.team_id),
            user_id=user_id,
            daily_actions=own("daily_actions_level", "off") == "act",
            lineup_alerts=bool(own("lineup_alerts_enabled", False)),
            alert_minutes_before=int(own("alert_minutes_before", DEFAULT_ALERT_MINUTES)),
        )
        if settings_.switched_on:
            out[settings_.team_id] = settings_
    return out


def game_days_from(today: date, count: int = DAYS_AHEAD) -> list[tuple[date, time]]:
    """`today` (when it has games with tip times) and the game days after it, `count` in all, with first tips (ET)."""
    from cv_core.db.models.nba.games import Game

    days: list[tuple[date, time]] = []
    first_tip = Game.get_earliest_game_time_on_date(today)
    if first_tip is not None:
        days.append((today, first_tip))
    day = today
    while len(days) < count:
        day = Game.next_game_date_after(day)
        if day is None:
            break
        first_tip = Game.get_earliest_game_time_on_date(day)
        if first_tip is not None:
            days.append((day, first_tip))
    return days


def settled_days(team_ids: Iterable[int], days: Iterable[date]) -> dict[int, set[tuple[str, date]]]:
    """{team: {(automation, day)}}: the days each automation is done for on each team."""
    from cv_core.db.models.notifications import NotificationLog

    ids, dates = sorted({int(t) for t in team_ids}), sorted(set(days))
    out: dict[int, set[tuple[str, date]]] = {t: set() for t in ids}
    if not ids or not dates:
        return out
    kind_of = {log_type: kind for kind, types in LOG_TYPES.items() for log_type in types}
    rows = (
        NotificationLog.select(NotificationLog.team_id, NotificationLog.notification_type,
                               NotificationLog.notification_date)
        .where(
            NotificationLog.team_id.in_(ids)
            & NotificationLog.notification_date.in_(dates)
            & NotificationLog.notification_type.in_(list(kind_of))
            & NotificationLog.status.in_(list(SETTLED_STATUSES))
        )
    )
    for row in rows:
        day = row.notification_date
        if isinstance(day, datetime):
            day = day.date()
        out.setdefault(int(row.team_id), set()).add((kind_of[row.notification_type], day))
    return out


def look(
    team_ids: Optional[Iterable[int]], now: datetime, ran: Optional[dict[int, Iterable[str]]] = None,
    held: Optional[Mapping[int, Mapping[str, datetime]]] = None,
) -> list[TeamLook]:
    """A look at each team named (every switched-on team when None) at `now` (aware).

    `ran`: what was just run on each team ({team: automations}), for the look after a run.
    `held`: what isn't to run again before a time ({team: {automation: when}}).
    A team named but not switched on (or gone) comes back with nothing to run and no next time.
    """
    named = None if team_ids is None else sorted({int(t) for t in team_ids})
    ran, held = ran or {}, held or {}
    teams = load_teams(named)
    today = now.astimezone(EASTERN).date()
    days = game_days_from(today)
    settled = settled_days(teams, [d for d, _ in days])
    looks = [look_at_team(team, now, days, settled.get(tid, set()), frozenset(ran.get(tid, ())), held.get(tid, {}))
             for tid, team in sorted(teams.items())]
    if named is not None:
        looks += [TeamLook(tid) for tid in named if tid not in teams]
    return looks
