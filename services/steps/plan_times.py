"""
Which nights and mornings are run as plans (services/steps/plans.py), and when each plan is first asked for.

From FROM on they are. An older one is run by its looks to its end (services/steps/night_flow.py,
services/steps/morning_flow.py), and a look at a newer one, whose time an older build had set, passes it on.

Going back, while gofer still has its Night.fire and Morning: set FROM to date(2099, 1, 1) here, and once that is
deployed cancel the open plans in Restate's screen (Plan, fire) and start gofer's `flows` again, which asks for the
night's and the morning's times anew. What a plan ran is in the run table, where the looks find it.

Blocking: the database.
"""

from __future__ import annotations

from datetime import date, datetime, time, timezone

from core.eastern import at_et
from cv_core.schedule_service import get_season_phase
from schemas.flows import LookAnswer, PlanName, Timer
from services.steps import post_game

FROM = date(2027, 1, 1)             # the first night, and the first morning. A day that hasn't begun when this goes in

MORNING_STARTS_ET = time(3, 15)     # after the fantasy day's turn at 3 AM ET, and the engine's rerun for it
MORNING_CLOSES_ET = time(23, 0)     # the next day starts fresh


def takes(day: date) -> bool:
    """Whether a night, or a morning, is run as a plan."""
    return day >= FROM


def night(night: date, now: datetime) -> list[Timer]:
    """When a night's plan is asked for: an hour after its games should have ended, in case live stats never calls
    them final. Nothing for a night without games, or one whose window has gone by. A plan that is under way or has
    closed pays no heed."""
    times = post_game.times(night, now)
    if times is None or times.state == "closed":
        return []
    return [timer("night", night, max(now, times.fallback_at))]


def morning(day: date, now: datetime) -> list[Timer]:
    """When a day's rankings are asked for."""
    if not in_season(day) or now >= at_et(day, MORNING_CLOSES_ET):
        return []
    return [timer("morning", day, max(now, at_et(day, MORNING_STARTS_ET)))]


def timer(plan: PlanName, day: date, at: datetime) -> Timer:
    return Timer(object="Plan", key=f"{plan}/{day.isoformat()}", due_at=at)


def hand_over(plan: PlanName, day: date) -> LookAnswer:
    """What a look at a night or a morning answers when a plan runs it: nothing is left here, and the plan is read
    now. (That says for itself when it is too early.)"""
    return LookAnswer(did="a plan runs it", timed=[timer(plan, day, datetime.now(timezone.utc))])


def in_season(day: date) -> bool:
    try:
        return get_season_phase(day) == "regular"
    except (FileNotFoundError, ValueError):
        return True                         # no calendar on this box: what the pipelines find decides
