"""
The little checks on this service's own work: that its jobs and pipelines run, that a night closes complete, that the
pricing model stays level. What used to send an alert by itself is a metric here, with its rule and what to do beside it.

Each records to the metrics proxy (the repo moxie), which keeps it, shows it on the dashboard's Overview, and tells the
owners: a critical one at once and again when it is over, a warning in the morning's one email. Recording returns at once and
never raises, and nothing may read a point back to decide anything. The data checks' own metric is beside them
(services/data_quality_service.py).

A point holds ids and fixed words: never a player's name, an address, or what an error said. That is in the logs, under the
run's id. All are declared in this one module for the reason that services/price_checks.py gives.
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from functools import partial
from typing import Any, Optional

from metrics_client import check, in_a_row, metric, often, silent

# How many failed runs of a job in a row are an alert. A job that isn't named takes `OF_A_JOB`.
IN_A_ROW = {
    "live-stats": 9,            # every five seconds while games are on: nine misses is 45 s
    "live-games": 5,            # the day's games, asked for again each minute: until then the clock goes by the list it has
    "live-plays": 18,           # beside live-stats, on its beat: a minute and a half without a play read, not a slow file
    "night-prices": 10,         # after each rerun of the engine: a miss costs the Model page one bar
    # One run an attempt, and a failed one is tried again within minutes
    "scheduled-pickups": 5,
    "stream-lanes": 5,
    "dime-asks": 5,
    # The durable flows' looks: one that isn't answered is tried again after 30 s, then a minute, two, four and every five
    **dict.fromkeys(("post-game", "daily-rankings", "engine-rerun", "day-turn", "data-quality", "preseason-market", "playoffs",
                     "pre-game", "news", "news-claims", "player-profiles", "schedule-sync", "late-scratch", "dime-checkins",
                     "metrics-morning", "metrics-clean-up", "metrics-silence"), 3),
    "team-looks": 5,            # a look at a team, of all the teams' together: one that fails comes back like the ones above
    "came-in": 1,               # whose team it is about, asked for up to two hours before it is a failed run
    "availability": 3,          # every two minutes
}
OF_A_JOB = 2


_keeps_failing = partial(
    in_a_row, level="critical", title="A job of gofer's keeps failing",
    do="Find it on the scheduler's timeline, on the dashboard's Data page: each failed run has the answer it got. If the "
       "service behind it is down, see its deploys on Railway.")

JOB = metric("job.run", "A run of a job that gofer started", subject="job", unit="ms", alert=[
    *(_keeps_failing(count, subjects=[job for job, its in IN_A_ROW.items() if its == count])
      for count in sorted(set(IN_A_ROW.values()))),
    _keeps_failing(OF_A_JOB),
])

# These run every few minutes or seconds, and their job's own rule says when they keep failing
POLLED = ("live_game_stats", "news_feed", "availability", "news_claims")

# The night tries a failed one again after 15 minutes until its window closes, and `NIGHT` says at once if one never ran
OF_A_NIGHT = ("player_game_stats", "player_ownership", "player_season_stats", "player_rolling_stats", "player_advanced_stats",
              "game_schedule", "team_stats", "daily_matchup_scores", "lineup_snapshots", "move_ledger", "game_plays")

PIPELINE = metric("pipeline.run", "A run of a pipeline", subject="pipeline", unit="ms", alert=[
    in_a_row(1, subjects=OF_A_NIGHT, level="warning", title="A post-game pipeline failed",
             do="Open the pipeline on the dashboard. If a later run went through, the night caught up by itself and there is "
                "nothing to run: read the error, in case it comes back."),
    in_a_row(1, level="critical", title="A pipeline failed",
             do="Open the pipeline on the dashboard: the run has the error. One that isn't tried again by itself can be run "
                "from there, before the next games tip off."),
    in_a_row(10, subjects=POLLED, level="warning", title="A pipeline that runs all day keeps failing",
             do="Open the pipeline on the dashboard: its runs have the error. Its source may be down, or have changed."),
    often(10, of=50, subjects=POLLED, level="warning", title="A pipeline that runs all day often fails",
          do="Open the pipeline on the dashboard: its runs have the error. What fails now and then is often its source being "
             "slow, or one item it can't read."),
])

WHOLE = metric("pipeline.whole", "A pipeline that ran got nearly everything it went for", subject="pipeline", unit="lost", alert=[
    in_a_row(1, level="warning", title="A pipeline came back with a lot missing",
             do="Open the pipeline on the dashboard: the run says what it lost and why. Run it again if that has passed."),
    in_a_row(3, subjects=("news_feed", "availability"), level="warning", title="A source keeps failing",
             do="Open the pipeline on the dashboard: its runs name the source that doesn't answer."),
    # A game whose box score isn't up yet is a few looks in a row at every tip
    in_a_row(24, subjects=("live_game_stats",), level="warning", title="Live box scores keep missing",
             do="Open live_game_stats on the dashboard while games are on. If the NBA's feed is behind, there is nothing to do."),
])
MOST_LOST = 0.2                 # more than this share of what a run went for is a lot

NIGHT = metric("post_game.night", "A night whose post-game window closed", alert=in_a_row(
    1, level="critical", title="A night closed with post-game pipelines that never ran",
    do="Run the ones it names from the Data page, for that date, before the next games tip off. Nothing fills them in "
       "later, and season totals taken during the games would be tonight's under the old date."))

HEALTH = metric("health", "What this service needs answers it", subject="check", unit="ms", alert=in_a_row(
    2, level="critical", title="The data platform can't reach what it needs",
    do="database: look at Postgres on Railway. private_server: look at data-platform's own log there, and restart it if its "
       "private half is gone."))

LINEUPS = check("lineup_alerts.backend", "The backend answered for the teams that a lineup look asked about", level="warning",
                title="Teams missed a lineup look",
                do="Look at the api service on Railway around that time. The teams are asked about again at the next look.")
MOST_UNANSWERED = 2             # teams in one look

FINDING = metric("model.finding", "What the scored nights say of the pricing model", subject="finding", alert=in_a_row(
    1, level="warning", title="The pricing model leans",
    do="Read the finding on the Model page, with what the nights since the last change of weights say. This closes once two "
       "weeks have gone by without it."))
FINDINGS = ("points_high", "points_low", "minutes_high", "minutes_low", "chance", "average")   # services/model_scores.py

ESPN_IDS = check("espn_id.clash", "No player's ESPN id is held by somebody else's row", level="warning",
                 title="Two players claim one ESPN id",
                 do="The point's detail has the ids. Clear espn_id on the row of nba.players that has it wrongly, and the "
                    "next run gives it to the right one.")

# Refused while ESPN doesn't answer, or takes nobody's sign-in: that is no silence, and nothing of ours is broken
LEAGUE_COPY = metric("league.copy", "Our copy of a fantasy league says what ESPN says", subject="league", alert=[
    in_a_row(1, level="warning", title="Our copy of a league is off",
             do="Search the data platform's log for league_copy_off: it says what differs. The desks and Dime read the copy, so "
                "if it is lineups, set LEAGUES_IN_FLOWS to false on the flows service, and they read ESPN again."),
    # Each league is held against ESPN every half hour, day and night
    silent(3, level="warning", title="Nobody looks at the leagues any more",
           do="The desks work, only slower: they read ESPN themselves. See the League objects in Restate, then the flows "
              "service's log. If LEAGUES_IN_FLOWS is false there, or the season is over, this is as it should be."),
])


def job_ran(job: str, ok: bool, *, at: datetime, ms: int, status: Optional[int]) -> None:
    """A run that gofer reported, started `at`: a report can come late, and what counts is the order they ran in. What the
    answer said stays in the run's own row."""
    if ok:
        JOB.ok(job=job, value=ms, at=at)
    else:
        JOB.failed("no answer" if status is None else f"HTTP {status}" if status >= 400 else "it answered that it failed",
                   job=job, value=ms, at=at)


def pipeline_ran(pipeline: str, run_id: object, seconds: float, *, processed: int = 0, lost: int = 0,
                 reasons: Mapping[str, int] = {}) -> None:
    """A run that went through, and whether it got what it went for."""
    PIPELINE.ok(pipeline=pipeline, value=seconds * 1000)
    of = processed + lost
    if lost == 0 or (processed > 0 and lost / of <= MOST_LOST):
        WHOLE.ok(pipeline=pipeline, value=lost)
        return
    why = ", ".join(f"{reason} {count}" for reason, count in sorted(reasons.items())) or "it didn't say why"
    WHOLE.failed(f"{lost} of {of} lost: {why}"[:300], pipeline=pipeline, value=lost, detail={"run": str(run_id)})


def pipeline_failed(pipeline: str, run_id: object, seconds: float, error: Exception, *, waiting: bool = False) -> None:
    """A run that didn't. One that found its source not there yet is a normal no: a later look runs it again, and the
    night's close says so if none ever did."""
    record = PIPELINE.refused if waiting else PIPELINE.failed
    record("its source isn't in yet" if waiting else type(error).__name__, pipeline=pipeline, value=seconds * 1000,
           detail={"run": str(run_id)})


def night_closed(night: date, missing: Iterable[str]) -> None:
    if never := sorted(missing):
        NIGHT.failed(f"never ran for {night}: {', '.join(never)}"[:300], night=night)
    else:
        NIGHT.ok(night=night)


_told: dict[str, tuple[bool, float]] = {}
EVERY_S = 60.0


def healthy(name: str, found: Mapping[str, Any]) -> None:
    """What /health found of one thing it needs. Anybody may ask that as often as they like, so a finding is recorded
    when it changes, and else once a minute."""
    ok, now = bool(found.get("ok")), time.monotonic()
    before, at = _told.get(name, (None, 0.0))
    if before is ok and now - at < EVERY_S:
        return
    _told[name] = (ok, now)
    if ok:
        HEALTH.ok(check=name, value=found.get("latency_ms"))
    else:
        HEALTH.failed(str(found.get("error") or "it doesn't answer")[:100], check=name)


def lineups_answered(unanswered: int, run_id: object) -> None:
    LINEUPS(unanswered <= MOST_UNANSWERED, saw=unanswered, why=f"{unanswered} teams got no answer", detail={"run": str(run_id)})


def model_scored(night: date, found: Mapping[str, str], lately: Iterable[str]) -> None:
    """What a night's scores say of the model: each finding by its key, and the ones that nights before it had `lately`.
    One of those that is gone tonight is neither here nor there: at the edge of the noise it comes and goes."""
    for finding in dict.fromkeys((*FINDINGS, *found)):
        if says := found.get(finding):
            FINDING.failed(says[:300], finding=finding, night=night)
        elif finding not in lately:
            FINDING.ok(finding=finding, night=night)


def espn_ids_claimed(clashes: list[dict[str, Optional[int]]], run_id: object) -> None:
    ESPN_IDS(not clashes, saw=len(clashes), why=f"{len(clashes)} players without their ESPN id",
             detail={"run": str(run_id), "clashes": clashes[:20]} if clashes else None)
