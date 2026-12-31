"""
ESPN's own day, read for the post-game pipelines that wait for its nightly batch: which scoring period
a league of ours is on, which one each team's stored totals cover, and whether an ESPN-gated pipeline has
something to store now (the reading half of services/facts/gates.espn_batch_gate).

Blocking (database and ESPN): call through `run_in_db_thread` from a route.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import NamedTuple, Optional

import pytz

from cv_core import schedule_service
from cv_core.logging import get_logger
from cv_core.sports import NBA
from services.facts.gates import GateDecision, espn_batch_gate, espn_fallback_at

log = get_logger("espn_watermark")

ESPN_AGAIN = timedelta(minutes=15)      # its batch comes in somewhere between 3 and 3:30 AM ET

_ESPN_ENDPOINT = (
    "https://lm-api-reads.fantasy.espn.com/apis/v3/games/fba/seasons/{}/segments/0/leagues/{}"
)


def _is_current_espn_season(league_info: dict) -> bool:
    """An ESPN team in this season's league (`settings.espn_year`).

    Saved teams from earlier seasons stay in `usr.teams`. Their leagues are
    over: ESPN answers with the last day of that season (day 175 in the
    2026-11-17 logs) and a matchup period no current snapshot is in, so they
    say nothing about tonight's batch. Lineup snapshots skip them the same way
    (`season_mismatch`).
    """
    from core.settings import settings

    if league_info.get("provider", "espn") != "espn":
        return False
    try:
        return int(league_info.get("year") or settings.espn_year) == settings.espn_year
    except (TypeError, ValueError):
        return False


def _first_espn_league():
    """(team, league_info) for the first ESPN team in this season, or (None, None).

    A single league is enough for both the gate and the watermark probe:
    `latestScoringPeriod` is ESPN's league-level day index, and every NBA league
    shares the same calendar. It has to be this season's league, though: the
    first team found used to be an earlier season's, so the gate compared day 175
    against this season's snapshots, never waited for ESPN, and spent its retry
    budget in the evening.
    """
    import json
    from cv_core.db.models.teams import Team
    from cv_core.db.saved_teams import of_an_account, plays
    from cv_core.db import credentials

    for team in Team.select().where(of_an_account() & plays(NBA)):
        try:
            stored = json.loads(team.league_info)
            if not _is_current_espn_season(stored):
                continue
            return team, credentials.hydrate(team, stored)
        except Exception:
            continue
    return None, None


def _fetch_espn_league(league_info, views):
    """One GET against a league. Returns the parsed payload, or None on any failure."""
    import requests  # noqa: TID251 ESPN's client
    from core.settings import settings

    endpoint = _ESPN_ENDPOINT.format(
        league_info.get("year", settings.espn_year), league_info.get("league_id")
    )
    resp = requests.get(
        endpoint,
        params={"view": views},
        cookies={
            "espn_s2": league_info.get("espn_s2", ""),
            "SWID": league_info.get("swid", ""),
        },
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()


def _espn_team_ids() -> list[int]:
    """Team ids of every account's saved ESPN team in this season's leagues.

    The gate compares ESPN's day index against what we stored **for each of
    them**: one team's newest row is not evidence about another's, and reading
    it as if it were is why a partial run could never retry the teams it
    missed. `league_info` is read unhydrated — the provider tag is not a secret
    and decrypting five credential blobs to read it would be silly. A team from
    an earlier season is scored against its own finished league, so its rows
    say nothing about tonight's batch and can hold the gate open every poll.
    """
    import json
    from cv_core.db.models.teams import Team
    from cv_core.db.saved_teams import of_an_account, plays

    ids = []
    for team in Team.select().where(of_an_account() & plays(NBA)):
        try:
            if _is_current_espn_season(json.loads(team.league_info)):
                ids.append(team.team_id)
        except Exception:
            continue
    return ids


def _espn_baselines(team_ids: list[int], matchup_period) -> dict[int, Optional[int]]:
    """team_id -> newest stored watermark in `matchup_period` (None if no row yet).

    Scoped to ESPN's *current* matchup period, so the first day of a new period
    reads as "not seeded" rather than inheriting the last period's watermark —
    which is how a period's day-0 row goes missing (PENDING_PROD_CHECKS #3).
    Falls back to the team's highest watermark overall when ESPN did not report
    a current period; that still answers "has ESPN moved past us", just without
    the seeding signal.
    """
    from peewee import fn
    from cv_core.db.models.stats.daily_matchup_score import DailyMatchupScore

    baselines: dict[int, Optional[int]] = {team_id: None for team_id in team_ids}
    if not team_ids:
        return baselines

    query = (
        DailyMatchupScore
        .select(
            DailyMatchupScore.team_id,
            fn.MAX(DailyMatchupScore.scoring_period_id).alias("watermark"),
        )
        .where(DailyMatchupScore.team_id.in_(team_ids))
        .group_by(DailyMatchupScore.team_id)
    )
    if matchup_period is not None:
        query = query.where(DailyMatchupScore.matchup_period == matchup_period)

    for row in query.dicts():
        baselines[row["team_id"]] = row["watermark"]
    return baselines


class EspnObservation(NamedTuple):
    """One look at ESPN's league status, shared by the probe and the gate."""

    latest_scoring_period: Optional[int]
    current_matchup_period: Optional[int]


def probe_espn_watermark() -> Optional[EspnObservation]:
    """Record one observation of ESPN's day watermark beside its materialized totals.

    Answers the one assumption the live-score watermark design rests on: that ESPN
    advances `status.latestScoringPeriod` at or *after* the moment matchup
    `totalPoints` absorbs the previous day. If it advances first, a snapshot taken
    in between records a watermark that overstates what its score covers, and the
    read path drops a day.

    The measurement is Δ = t(totalPoints changes) − t(latestScoringPeriod changes),
    taken across a night of these log lines. **Δ ≤ 0 means the assumption holds**,
    and with it the backend's `live_window_from_watermark` (on by default). See
    docs/PENDING_PROD_CHECKS.md #4.

    `latestScoringPeriod` is undefined or 0 before opening night, so a preseason
    reading says nothing.

    Instrumentation only: never raises, never affects whether a pipeline runs.
    Returns the observation so the gate can reuse this request instead of
    making a second one.
    """
    try:
        _, league_info = _first_espn_league()
        if not league_info:
            return None

        payload = _fetch_espn_league(league_info, ["mSettings", "mMatchup"])
        status = payload.get("status", {}) or {}
        latest_scoring_period = status.get("latestScoringPeriod")
        current_matchup_period = status.get("currentMatchupPeriod")

        # totalPoints for the current matchup period. Both sides are logged: they
        # move together in ESPN's batch, so either changing marks the same instant.
        home_total = away_total = None
        for matchup in payload.get("schedule") or []:
            if matchup.get("matchupPeriodId") == current_matchup_period:
                home_total = (matchup.get("home") or {}).get("totalPoints")
                away_total = (matchup.get("away") or {}).get("totalPoints")
                break

        log.info(
            "espn_watermark_probe",
            latest_scoring_period=latest_scoring_period,
            current_matchup_period=current_matchup_period,
            home_total_points=home_total,
            away_total_points=away_total,
        )
        return EspnObservation(latest_scoring_period, current_matchup_period)
    except Exception as exc:
        log.warning("espn_watermark_probe_failed", error=type(exc).__name__)
        return None


def night_period(night: date) -> Optional[int]:
    """ESPN's scoring period for the night (its batch moves ESPN one past it), or None outside the season."""
    try:
        return schedule_service.season_day(night)
    except Exception as e:
        log.warning("post_game_night_period_unknown", nba_date=str(night), error=str(e)[:200])
        return None


@dataclass(frozen=True)
class EspnDay:
    """ESPN's scoring period, which its nightly batch moves on, against what is stored of our teams."""

    leagues: bool               # somebody has an ESPN team this season
    period: Optional[int]       # none: ESPN couldn't be read, or didn't say
    behind: int                 # teams whose stored totals don't cover that period, or that have none this matchup

    def waits(self, night: date, now: datetime, stored: bool) -> Optional[datetime]:
        """When the night's totals can be there to store, or None when there is something to store now.

        They are once ESPN is on a period that a team of ours isn't stored for. From 3:30 AM ET on they are taken as
        they are, once: ESPN may be unreadable here, and readable to the run. `stored`: this morning's have been.
        """
        if not self.leagues or self.period is not None and self.behind:
            return None
        if stored:
            return now + ESPN_AGAIN
        fallback = espn_fallback_at(night)
        return min(now + ESPN_AGAIN, fallback) if now < fallback else None

    def past(self, night: date) -> bool:
        """Whether the night's own batch is stored: ESPN is past the night's period, and no team is behind it. What
        was stored before that is an older night's (one that was missed), or what was there at 3:30 AM."""
        of_the_night = night_period(night)
        return not self.leagues or (
            not self.behind and self.period is not None and of_the_night is not None and self.period > of_the_night)


def espn_day() -> EspnDay:
    """ESPN's day as it stands now. Blocking: the database and ESPN."""
    team, _ = _first_espn_league()
    if team is None:
        return EspnDay(leagues=False, period=None, behind=0)
    seen = probe_espn_watermark() or EspnObservation(None, None)
    return EspnDay(leagues=True, period=seen.latest_scoring_period, behind=teams_behind(seen))


def teams_behind(seen: EspnObservation) -> int:
    """How many teams' stored totals don't cover the period ESPN is on (all of them, while it isn't known)."""
    stored = _espn_baselines(_espn_team_ids(), seen.current_matchup_period).values()
    return sum(period is None or seen.latest_scoring_period is None or period < seen.latest_scoring_period
               for period in stored)


def scoring_period_advanced(
    nba_date: date,
    observed: Optional[EspnObservation] = None,
    succeeded_tonight: bool = False,
    attempts_tonight: int = 0,
) -> GateDecision:
    """Should an ESPN-gated pipeline run on this poll?

    The I/O half of `gates.espn_batch_gate`: reads ESPN's league status (reusing
    `probe_espn_watermark`'s response when this poll already made one) and the
    stored watermarks, then hands both to the pure decision.

    Args:
        nba_date: the game date this batch covers — the 02:30 CST fallback is
            anchored to the morning after it, not to a bare hour-of-day.
        observed: `latestScoringPeriod` / `currentMatchupPeriod` already fetched
            this poll; passing it avoids a second identical request.
        succeeded_tonight: the pipeline already completed since the window opened.
        attempts_tonight: runs started since the window opened (the retry budget).
    """
    from core.settings import settings

    now_cst = datetime.now(pytz.timezone("US/Central"))
    espn_team, espn_league_info = _first_espn_league()

    if not espn_team or not espn_league_info:
        return espn_batch_gate(
            now_cst=now_cst,
            nba_date=nba_date,
            league_present=False,
            espn_period=None,
            baselines={},
            succeeded_tonight=succeeded_tonight,
            attempts_tonight=attempts_tonight,
            max_attempts=settings.espn_gate_max_attempts,
        )

    if observed is None:
        try:
            payload = _fetch_espn_league(espn_league_info, "mSettings")
            status = payload.get("status", {}) or {}
            observed = EspnObservation(
                status.get("latestScoringPeriod"), status.get("currentMatchupPeriod")
            )
        except Exception as e:
            log.warning("espn_peek_failed", error=str(e))
            observed = EspnObservation(None, None)

    baselines = _espn_baselines(_espn_team_ids(), observed.current_matchup_period)

    return espn_batch_gate(
        now_cst=now_cst,
        nba_date=nba_date,
        league_present=True,
        espn_period=observed.latest_scoring_period,
        baselines=baselines,
        succeeded_tonight=succeeded_tonight,
        attempts_tonight=attempts_tonight,
        max_attempts=settings.espn_gate_max_attempts,
    )
