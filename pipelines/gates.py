"""
Batch gate decisions, as pure functions.

The pre-game and post-game endpoints decide, each time cron-runner calls them
(a clock for pre-game; an event or a due time for post-game), whether there is
work to do. Those decisions used to be inline in `api/v1/pipelines.py`,
where the only way to test them was to re-implement them in the test file —
which is what `tests/unit/test_gating.py` did, so a bug in the endpoint and its
copy in the test agreed with each other. Everything here takes its inputs
explicitly (clock included) and returns a decision plus a stable reason slug,
so the endpoint is an I/O shell and the tests exercise the real code.

Reason slugs are load-bearing: they go into the log line, into
`nba.pipeline_batches.reason`, and into test assertions. Treat them as an
interface.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Mapping, Optional

import pytz

CENTRAL = pytz.timezone("US/Central")
EASTERN = pytz.timezone("US/Eastern")

# The hour ESPN's nightly batch is assumed to have landed by, after which the
# gate stops waiting for `latestScoringPeriod` to advance. Anchored to the day
# *after* the NBA date, never to a bare hour-of-day.
ESPN_FALLBACK_TIME_CST = time(2, 30)

# The post-game window never closes before this hour on the morning after the
# NBA date: an hour past the ESPN fallback. The window's own length is counted
# from the last tip, so on a night whose last game tips at 9 PM ET it closed at
# 03:00 ET, 02:00 CST, the minute `daily_matchup_scores` is first allowed to
# run (`earliest_run_time_cst`). That pipeline then never ran after ESPN's
# nightly batch, the next day's score snapshot was never written, and the Week
# desk's live score fell back to an older snapshot (all zeros on a period's
# second day, 2026-11-17).
POST_GAME_CLOSE_FLOOR_CST = time(3, 30)


@dataclass(frozen=True)
class GateDecision:
    """Whether to run, and why — the `why` is what gets logged and stored."""

    run: bool
    reason: str
    detail: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Window:
    """A batch's time window, and where `now` sits relative to it.

    `state` is "before", "open" or "closed". "closed" is the interesting one:
    it is the moment the night's last chance has passed, which is when the
    post-game endpoint checks whether anything was missed.
    """

    opens_at: datetime
    closes_at: Optional[datetime]
    state: str

    @property
    def open(self) -> bool:
        return self.state == "open"

    @property
    def closed(self) -> bool:
        return self.state == "closed"


# ---------------------------------------------------------------------------
# Pre-game
# ---------------------------------------------------------------------------


def pre_game_window(
    now_et_naive: datetime,
    first_game_time: time,
    nba_date: date,
    window_minutes: int,
) -> Window:
    """Opens `window_minutes` before the first tip and never closes.

    Pre-game work stays useful right up to tip-off (and past it, for the teams
    playing later), so there is no upper bound — the per-pipeline dedup is what
    stops it repeating.
    """
    opens_at = datetime.combine(nba_date, first_game_time) - timedelta(
        minutes=window_minutes
    )
    state = "open" if now_et_naive >= opens_at else "before"
    return Window(opens_at=opens_at, closes_at=None, state=state)


# ---------------------------------------------------------------------------
# Post-game
# ---------------------------------------------------------------------------


def post_game_close_floor(nba_date: date) -> datetime:
    """`POST_GAME_CLOSE_FLOOR_CST` on the morning after `nba_date`, as naive ET.

    Naive ET because that is the frame `post_game_window` works in.
    """
    aware = CENTRAL.localize(
        datetime.combine(nba_date + timedelta(days=1), POST_GAME_CLOSE_FLOOR_CST)
    )
    return aware.astimezone(EASTERN).replace(tzinfo=None)


def post_game_window(
    now_et_naive: datetime,
    latest_game_time: time,
    nba_date: date,
    estimated_duration_minutes: int,
    window_minutes: int,
    closes_no_earlier_than: Optional[datetime] = None,
) -> Window:
    """Opens when the last game is estimated to have ended, closes `window_minutes` later.

    `closes_no_earlier_than` (naive ET) holds the close back on an early night,
    so pipelines gated on the small hours (`earliest_run_time_cst`, the ESPN
    batch gate) still get polls; the endpoint passes `post_game_close_floor`.
    It never brings a late night's close forward.
    """
    opens_at = datetime.combine(nba_date, latest_game_time) + timedelta(
        minutes=estimated_duration_minutes
    )
    closes_at = opens_at + timedelta(minutes=window_minutes)
    if closes_no_earlier_than is not None:
        closes_at = max(closes_at, closes_no_earlier_than)

    if now_et_naive < opens_at:
        state = "before"
    elif now_et_naive <= closes_at:
        state = "open"
    else:
        state = "closed"
    return Window(opens_at=opens_at, closes_at=closes_at, state=state)


def tonight_since(nba_date: date, latest_game_time: time) -> datetime:
    """The cutoff for "ran tonight": the night's last tip, as naive UTC (the run table's frame).

    It was the window's opening (the last tip plus the estimated game length).
    The night now starts when live stats says every game is final and stored
    (`slate.final`), which on a quick night comes before that estimate, and a
    run then has to count as tonight's. Last night's runs are all before
    tonight's last tip.
    """
    return (
        EASTERN.localize(datetime.combine(nba_date, latest_game_time))
        .astimezone(pytz.utc)
        .replace(tzinfo=None)
    )


def earliest_run_at(nba_date: date, earliest_cst: time) -> datetime:
    """A pipeline's `earliest_run_time_cst` on the morning after `nba_date`, aware.

    The gate compared the time of day alone, so on the night itself any hour
    past it passed: at 23:45 CST on 2026-12-12 (05:45Z), `lineup_snapshots`
    and `daily_matchup_scores` ran two hours before their 02:00 CST.
    """
    return CENTRAL.localize(datetime.combine(nba_date + timedelta(days=1), earliest_cst))


def espn_fallback_at(nba_date: date) -> datetime:
    """02:30 CST on the morning **after** `nba_date` — aware.

    Anchoring to the date is the whole point. The rule this replaces was
    `hour > 2 or (hour == 2 and minute >= 30)`, which is true at 21:00 as
    surely as at 03:00, so the fallback fired the moment the post-game window
    opened and ESPN's scoring period was never actually consulted outside
    00:00–02:29 CST.
    """
    return CENTRAL.localize(
        datetime.combine(nba_date + timedelta(days=1), ESPN_FALLBACK_TIME_CST)
    )


def espn_batch_gate(
    *,
    now_cst: datetime,
    nba_date: date,
    league_present: bool,
    espn_period: Optional[int],
    baselines: Mapping[int, Optional[int]],
    succeeded_tonight: bool,
    attempts_tonight: int,
    max_attempts: int,
) -> GateDecision:
    """Should an ESPN-gated pipeline run on this poll?

    The question is "has ESPN's nightly batch landed", and the answer is
    `latestScoringPeriod` having moved past the watermark on our newest stored
    snapshot. Everything else here is about the cases where that comparison
    cannot be made.

    Args:
        now_cst: current time, aware, Central.
        nba_date: the ET game date this batch covers; the fallback is anchored
            to the morning after it.
        league_present: any ESPN team is configured at all. When none is, there
            is nothing to gate on — but the pipeline still has Yahoo teams to
            write, so it runs once rather than every poll.
        espn_period: `status.latestScoringPeriod`, or None when the lookup
            failed or the field was absent.
        baselines: team id -> the newest watermark stored for that team **in
            ESPN's current matchup period**, or None when the team has no
            snapshot in that period yet. A None is how a new matchup period
            gets seeded and how a team a partial run missed gets retried; the
            old gate read a single team's newest row across all periods and
            used it as an oracle for everyone.
        succeeded_tonight: this pipeline already completed successfully since
            the window opened.
        attempts_tonight: runs started since the window opened, successful or
            not. Bounds retries — the old gate returned True on every ESPN
            error, so an outage meant a failing run every 15 minutes all night.
        max_attempts: retry budget for the night.

    Returns:
        GateDecision. `reason` is a stable slug; `detail` carries the numbers
        worth having in the log line.
    """
    fallback_at = espn_fallback_at(nba_date)
    past_fallback = now_cst >= fallback_at
    budget_left = attempts_tonight < max_attempts
    detail = {
        "espn_period": espn_period,
        "attempts_tonight": attempts_tonight,
        "past_fallback": past_fallback,
        "fallback_at": fallback_at.isoformat(),
    }

    def decide(run: bool, reason: str, **extra) -> GateDecision:
        return GateDecision(run=run, reason=reason, detail={**detail, **extra})

    if not league_present:
        if succeeded_tonight:
            return decide(False, "no_espn_league_already_ran")
        if not budget_left:
            return decide(False, "attempts_exhausted")
        return decide(True, "no_espn_league")

    if espn_period is None:
        # No usable signal from ESPN. Running now would hit the same API the
        # pipeline itself needs, so wait for the fallback rather than burning
        # the retry budget on a provider that is already answering badly.
        if succeeded_tonight:
            return decide(False, "espn_unavailable_already_ran")
        if not budget_left:
            return decide(False, "attempts_exhausted")
        if past_fallback:
            return decide(True, "time_fallback_espn_unavailable")
        return decide(False, "espn_unavailable_waiting")

    behind = [
        team_id
        for team_id, watermark in baselines.items()
        if watermark is None or watermark < espn_period
    ]
    unseeded = [team_id for team_id, w in baselines.items() if w is None]

    if behind:
        if not budget_left:
            return decide(
                False,
                "attempts_exhausted",
                teams_behind=len(behind),
                teams_unseeded=len(unseeded),
            )
        return decide(
            True,
            "period_advanced",
            teams_behind=len(behind),
            teams_unseeded=len(unseeded),
        )

    # Every team's stored watermark already covers ESPN's current period, so
    # the batch we are waiting for has not landed. This is also what stops the
    # re-runs a successful night used to produce: the old fallback returned
    # True before this comparison, so from 02:30 the pipeline re-ran on every
    # poll until the window closed.
    if succeeded_tonight:
        return decide(False, "period_unchanged_already_ran")
    if past_fallback and budget_left:
        return decide(True, "time_fallback_no_advance")
    if past_fallback:
        return decide(False, "attempts_exhausted")
    return decide(False, "period_unchanged")


# ---------------------------------------------------------------------------
# A look at a post-game night
# ---------------------------------------------------------------------------
#
# The night is looked at when something happens (live stats calls every game
# final, a batch ends) and when it is due: a time gate opens, a failed run's
# retry comes round, ESPN's batch is waited for, the window closes. Each look
# says what runs now and when the night is next due; nothing polls it.

# How long a failed run, or a wait on ESPN's batch, holds before the next look:
# the old poll's cadence, now only for a night that needs it.
POST_GAME_RETRY = timedelta(minutes=15)

# A night live stats never calls final is still looked at this long after the
# window's estimated opening, and every 15 minutes from then until its games are.
POST_GAME_FALLBACK_AFTER_OPEN = timedelta(minutes=60)

# ESPN gate answers (espn_batch_gate's slugs) by what they leave to do.
ESPN_WAITING = frozenset({"period_unchanged", "espn_unavailable_waiting"})
ESPN_RAN = frozenset({"period_unchanged_already_ran", "espn_unavailable_already_ran"})


@dataclass(frozen=True)
class NightPipeline:
    """What one look knows of one post-game pipeline. Times are aware."""

    name: str
    depends_on: tuple[str, ...] = ()
    running: bool = False
    succeeded: bool = False                     # a success tonight
    failed_at: Optional[datetime] = None        # tonight's newest run started then and failed
    last_started_at: Optional[datetime] = None  # tonight's newest run started then, however it ended
    not_before: Optional[datetime] = None       # its time gate (`earliest_run_at`)
    espn_gate: Optional[GateDecision] = None    # its ESPN gate's answer, when it has one


@dataclass(frozen=True)
class NightLook:
    """What a look found: what runs now, what waits and until when, what is settled."""

    run: tuple[str, ...]
    decisions: dict
    waits: dict                                 # name -> aware time it is next due
    settled: frozenset                          # nothing left to do tonight (ran, or gave up)
    names: tuple[str, ...]

    @property
    def complete(self) -> bool:
        """Nothing runs, nothing waits, and every pipeline is settled: the night is done."""
        return not self.run and not self.waits and self.settled >= set(self.names)

    @property
    def time_gated(self) -> list[str]:
        return [n for n, d in self.decisions.items() if d.get("reason") == "time_gated"]

    def next_at(self, closes_at: datetime) -> datetime:
        """When the night is next due: its soonest wait, and never after the window closes.

        A night with nothing to wait for but not complete (a pipeline gave up,
        or waits on one that did) is next due at the close, for the sweep.
        """
        return min([*self.waits.values(), closes_at])


def _past_the_night(gate: GateDecision, night_period: Optional[int]) -> bool:
    """Has the night's own batch been stored? ESPN is past the night's period, and no team is behind it.

    A gate that says the pipeline ran with no team behind says every team's
    stored period covers ESPN's; ESPN's period past the night's means that is
    tonight's batch. With either unknown (ESPN unreadable, a night outside the
    regular season), it has not been shown.
    """
    espn_period = (gate.detail or {}).get("espn_period")
    return night_period is not None and espn_period is not None and espn_period > night_period


def look_at_night(
    pipelines: list[NightPipeline],
    now: datetime,
    espn_fallback: datetime,
    night_period: Optional[int] = None,
) -> NightLook:
    """Decide one look at a post-game night. `pipelines` in registry order (dependencies first).

    Per pipeline, in order: one already running is looked at again in 15
    minutes; one before its time gate waits for it; an ESPN-gated one does what
    its gate says (run, or wait for ESPN's batch until the fallback), and once
    it has run tonight it is settled only when what it stored is past the
    night's own scoring period (`night_period`, ESPN's id for the night: its
    batch moves ESPN one past it). Until then it is watched every 15 minutes
    until the window closes, so a period that advances again runs it again: a
    run that caught up on a missed night before tonight's batch, or ran on the
    fallback, stored an older period. Any other one runs unless it ran tonight. A pipeline about to run again is held
    until 15 minutes after its last run started tonight: a failed run is
    retried then, and an ESPN-gated one that ran and left a team behind (a
    success that skipped a team whose totals were not in yet) spends its retry
    budget at the old poll's pace, not back to back. Last, a pipeline due to
    run whose dependency has not run tonight and is not running in this batch
    waits on it, with no time of its own: its dependency's run or wait is what
    brings the next look.
    """
    decisions: dict[str, dict] = {}
    waits: dict[str, datetime] = {}
    settled: set[str] = set()
    run: list[str] = []
    succeeded = {p.name for p in pipelines if p.succeeded}

    def wait(p: NightPipeline, until: datetime, reason: str) -> None:
        until = max(until, now + timedelta(minutes=1))
        waits[p.name] = until
        decisions[p.name] = {"decision": "skip", "reason": reason, "until": until.isoformat()}

    for p in pipelines:
        if p.running:
            wait(p, now + POST_GAME_RETRY, "already_running")
            continue
        if p.not_before is not None and now < p.not_before:
            wait(p, p.not_before, "time_gated")
            continue

        reason = "due"
        if p.espn_gate is not None:
            gate = p.espn_gate
            if not gate.run:
                if gate.reason in ESPN_WAITING:
                    wait(p, min(now + POST_GAME_RETRY, espn_fallback), gate.reason)
                elif gate.reason in ESPN_RAN and not _past_the_night(gate, night_period):
                    # It ran tonight, but not on tonight's batch: one that caught
                    # up on a missed night, or ran on the fallback, leaves ESPN's
                    # next period still to come. A period that advances before
                    # the window closes runs it again.
                    wait(p, now + POST_GAME_RETRY, gate.reason)
                else:
                    settled.add(p.name)
                    decisions[p.name] = {"decision": "skip", "reason": gate.reason}
                continue
            reason = gate.reason
        elif p.succeeded:
            settled.add(p.name)
            decisions[p.name] = {"decision": "skip", "reason": "already_ran"}
            continue

        if p.failed_at is not None and now < p.failed_at + POST_GAME_RETRY:
            wait(p, p.failed_at + POST_GAME_RETRY, "retry_after_failure")
            continue
        if p.last_started_at is not None and now < p.last_started_at + POST_GAME_RETRY:
            wait(p, p.last_started_at + POST_GAME_RETRY, "retry_pacing")
            continue

        unmet = [d for d in p.depends_on if d not in succeeded and d not in run]
        if unmet:
            decisions[p.name] = {"decision": "skip", "reason": "waiting_on_dependencies", "unmet": unmet}
            continue

        run.append(p.name)
        decisions[p.name] = {"decision": "run", "reason": reason}

    for p in pipelines:
        if p.espn_gate is not None and p.espn_gate.detail and p.name in decisions:
            decisions[p.name]["espn"] = dict(p.espn_gate.detail)

    return NightLook(
        run=tuple(run),
        decisions=decisions,
        waits=waits,
        settled=frozenset(settled),
        names=tuple(p.name for p in pipelines),
    )


# The preseason-market pull is only meaningful while draft prep is live:
# ESPN publishes draft ranks/ADP from late summer, and they stop mattering
# once the season is underway.
PRESEASON_MARKET_OPENS = (8, 15)    # Aug 15
PRESEASON_MARKET_CLOSES = (10, 31)  # Oct 31


def preseason_market_window(today: date) -> GateDecision:
    """Whether the preseason-market pipeline should pull today (Aug 15 – Oct 31)."""
    opens = date(today.year, *PRESEASON_MARKET_OPENS)
    closes = date(today.year, *PRESEASON_MARKET_CLOSES)
    detail = {"opens": str(opens), "closes": str(closes)}
    if opens <= today <= closes:
        return GateDecision(True, "preseason_window_open", detail)
    return GateDecision(False, "outside_preseason_window", detail)
