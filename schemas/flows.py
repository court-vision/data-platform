"""
The messages of the durable flows on Restate (Backboard row `restate-flows`) that run game nights and read
the outside sources: what the flows service's Night, Morning, Plan, Calendar, Source and NewsReader objects ask
this service's step routes (api/v1/flows.py) and what they answer, and what an object is told from outside
(live stats' state of the night, a beat of the clock for a source, a poke of the pricing engine, and a night to run again).

These models are the only place a message is described. `api/contract.py` writes them out as this
service's contract, the type registry (court-vision/typestry) generates the flows service's Go types from
that, and CI publishes a change (.github/workflows/contract.yml). So what a field is is said here, in the
docstrings and descriptions, and shows up beside the type on the other side.

**A change has to suit a build that doesn't have it yet.** The two ends deploy at different times, and
Restate keeps a message in its journal across a deploy. So a message only gains fields that may be left
out, and a set of words only gains words. Anything else is a new message beside the old one; what is
going away is marked `deprecated` in one release and deleted in a later one. The registry's check
refuses the rest.
"""

from __future__ import annotations

from datetime import date
from typing import Annotated, Literal, Optional, Self

from pydantic import AwareDatetime, Field, model_validator

from cv_core.flows import Command, Message, Words
from schemas.common import BaseResponse

# ------------------------------- ids ------------------------------- #
# Named (`type`), so each stays a type of its own in the contract and in Go, where one can't be passed
# for another.

type NbaPlayerId = Annotated[int, Field(description="a player in the NBA's numbering (nba.players.id)")]
type TeamId = Annotated[int, Field(gt=0, description="a team someone saved in Court Vision (usr.teams.team_id), "
                                                     "not an NBA team")]
type LeagueId = Annotated[int, Field(gt=0, description="a fantasy league as Court Vision keeps it (usr.leagues.id), not "
                                                       "ESPN's number for it")]
type NewsItemId = Annotated[int, Field(gt=0, description="a stored news item (nba.news_items.id)")]


# ------------------------------- objects and their times ------------------------------- #

type TimedObject = Annotated[
    Literal["Night", "Morning", "Plan", "Calendar", "Source", "NewsReader", "Team", "League"],
    Field(description="An object of the flows service that this service gives a time."),
    Words({
        "Plan": "a list of pipelines run for one date, by the list's name and the date: `night/2026-12-28`",
        "Night": "one game night, by its date: the post-game pipelines",
        "Morning": "one day's rankings, by its date: the projection, the boards, the scores and the analyst",
        "Calendar": "a job of the calendar, by its name",
        "Source": "an outside source, by its name: read on the clock's beat",
        "NewsReader": "what the stored news says about a player's next game, read by a model. The key is `nba`",
        "Team": "a team somebody saved, by its id. Not given a time from here any more: the backend is told what came "
                "in, and says whose times it moves",
        "League": "a fantasy league somebody here has a team in, by its id: whether ESPN's answer about it has changed",
    }),
]

type CalendarJob = Annotated[
    Literal["day-turn", "data-quality", "preseason-market", "playoffs", "pre-game"],
    Field(description="A job that comes round on the calendar."),
    Words({
        "day-turn": "3:05 AM ET, once the fantasy day has turned: the engine prices the new day, and the day's "
                    "morning and night get their times",
        "data-quality": "7:00 AM ET: the morning check",
        "preseason-market": "11:00 UTC each day of the draft-prep window: ESPN's draft market, then our projection",
        "playoffs": "06:00 UTC each postseason morning: the bracket, then the postseason's box scores",
        "pre-game": "gone: a team's daily actions and lineup are its own object's, which the backend answers for. A look "
                    "at it does nothing and times no other",
    }),
]


class Timer(Message):
    """When an object has to look next."""

    object: TimedObject
    """which kind of object"""
    key: str
    """which one"""
    due_at: AwareDatetime
    """when it is due"""


class Timers(Message):
    """Every time that is set as the database has it now: what the flows service restores its own from."""

    timers: list[Timer]
    """one per object that has something to come back for"""


class TimersStepResp(BaseResponse):
    """The envelope around the timers."""

    data: Optional[Timers] = None


# ------------------------------- outside sources ------------------------------- #

type SourceName = Annotated[
    Literal["availability", "news", "profiles", "schedule"],
    Field(description="An outside source that can't tell us when it changes, so gofer's clock has it read on a beat."),
    Words({
        "availability": "who is out: the NBA's injury report, ESPN's lists and the box scores before a tip. Every 2 "
                        "minutes",
        "news": "the news feeds. Every 5 minutes",
        "profiles": "which NBA team each player is on. Daily",
        "schedule": "the NBA's schedule: tip times, moved and postponed games. Daily",
    }),
]

type Verdict = Annotated[
    Literal["out", "doubtful", "questionable", "day_to_day", "probable", "available", "unknown"],
    Field(description="Whether a player plays, as every source together has it."),
    Words({
        "out": "he doesn't play",
        "doubtful": "he most likely doesn't",
        "questionable": "it is open",
        "day_to_day": "he is hurt, and nobody has said more about the game",
        "probable": "he most likely plays",
        "available": "he plays, or nothing says he doesn't",
        "unknown": "the sources don't settle it",
    }),
]


class Tick(Message):
    """The clock's beat for a source: read it now."""

    at: AwareDatetime
    """when the beat was"""


class LateScratch(Message):
    """A player's verdict for a game not yet tipped has changed, and teams that have him may want a swap."""

    player_id: NbaPlayerId
    """who"""
    game_date: date
    """the night of his game, an Eastern date"""
    verdict: Verdict
    """what it is now: out, doubtful or available"""
    previous_verdict: Optional[Verdict] = None
    """what it was; none: he had no verdict before"""
    reason: Optional[str] = None
    """the injury, as the source words it"""
    source: Optional[str] = None
    """which source decided it (nba.player_availability.decided_by)"""
    changed_at: AwareDatetime
    """when it changed: with the player and the night, which change this is"""


class VerdictKey(Message):
    """A player's verdict for one night, by its key: the reader reads the rest from the database."""

    player_id: NbaPlayerId
    """who"""
    game_date: date
    """the night, an Eastern date"""


class CameIn(Message):
    """What a look found that somebody's team may be about. Whose it is, is the backend's to say."""

    verdicts: list[VerdictKey]
    """the players whose verdict became news before their game's tip"""
    news: list[NewsItemId]
    """the news items stored that are about a player"""
    schedule_moved: bool = False
    """a game was added, dropped or moved to another day or time"""


class Heard(Message):
    """What has come in about the players on a team Dime listens for. No answer has one any more (CameIn)."""

    team_id: TeamId
    """which team"""
    verdicts: list[VerdictKey]
    """the players whose verdict changed"""
    news: list[NewsItemId]
    """the news items about its players"""


# ------------------------------- looks ------------------------------- #


class NightMemory(Message):
    """What a Night object keeps of its night between looks: each answer carries the whole of it, and the
    next look sends it back."""

    final: bool = False
    """live stats has every game final and stored"""
    game_logs: bool = False
    """the night's game log and season lines are stored, and what reads them has been told"""
    batch: Optional[str] = None
    """the record (nba.pipeline_batches) of the stretch of pipelines now running, while one is"""
    schedule: Optional[str] = None
    """what the games ahead read as when the last look answered (a fingerprint), so that a change is passed on"""


class Look(Message):
    """An object asks what there is to do now."""

    due_at: Optional[AwareDatetime] = None
    """when it was due: a look that comes late is for the moment it was set for"""
    night: Optional[NightMemory] = None
    """a Night's memory"""
    mark: Optional[str] = None
    """the object's mark, as its last answer gave it; none: it has none yet"""
    open_until: Optional[AwareDatetime] = None
    """a League's: somebody has it open until then; none: nobody has"""


class LeagueAt(Message):
    """Where our copy of a league stands: its version goes up with every change to what we keep of the league.

    The live wire passes it on to the open pages, which read the league again. Anybody can listen to the wire, so
    it never says more about a league than this."""

    league_id: LeagueId
    version: int


class LookAnswer(Message):
    """What one look did, and what follows from it. A look does one thing (runs one pipeline, say) and
    answers now as its next time while there is more, so each thing is a step of its own in the flow.

    A pipeline that failed is an answer like any other, with the time it is tried again."""

    did: str
    """what it did or found, in words, for the logs"""
    due_at: Optional[AwareDatetime] = None
    """when the object looks next; none when there is nothing left to come back for"""
    reprice: bool = False
    """what the pricing engine reads has moved: it is poked"""
    timed: list[Timer]
    """the times this sets for other objects"""
    night: Optional[NightMemory] = None
    """a Night's memory from here on"""
    mark: Optional[str] = None
    """what the next look has to know of this one, for the object to keep and send back, unread; none: what it
    keeps stands. A Source's says how far it has passed on what it stored: an answer carries everything since
    the mark it was sent, so one that is lost loses nothing"""
    late_scratches: list[LateScratch] = []
    """the verdict changes teams may want a swap for, oldest first: each goes to its LateScratch object"""
    heard: Annotated[list[Heard], Field(deprecated=True)] = []
    """what Dime hears, by team. The backend works that out now, from what came in"""
    came_in: Optional[CameIn] = None
    """what the backend is told, for the teams it is about; none: nothing of that kind"""
    league: Optional[LeagueAt] = None
    """a League's: where our copy of it stands now, whether or not this look changed it, so that a version that
    didn't get through to the open pages goes with the next look; none: there is no copy, or ESPN didn't answer"""


class LookStepResp(BaseResponse):
    """The envelope around a look's answer."""

    data: Optional[LookAnswer] = None


# ------------------------------- plans ------------------------------- #

type PlanName = Annotated[
    Literal["night", "morning", "backfill"],
    Field(description="A list of pipelines that are run for a date."),
    Words({
        "night": "what a game night leaves to do, by its date: from its last final to the small hours after",
        "morning": "a day's rankings, by its date: the projection, the boards, the scores and the analyst",
        "backfill": "a past night's pipelines once more, because somebody asked. It has no part in the night's own",
    }),
]

type Outcome = Annotated[
    Literal["done", "not_ready", "failed", "busy"],
    Field(description="How a run of a pipeline went."),
    Words({
        "done": "it stored what it is for",
        "not_ready": "its source doesn't have it yet",
        "failed": "it broke",
        "busy": "another run of the same pipeline is going",
    }),
]


class PlanStep(Message):
    """One pipeline of a plan, and what the flow has to know to run it at the right time."""

    pipeline: str
    """which one"""
    after: list[str] = []
    """the pipelines of the plan that have to be done first"""
    without_them_at: Optional[AwareDatetime] = None
    """when it goes ahead without those; none: it never does"""
    not_before: Optional[AwareDatetime] = None
    """when its source has it at the earliest; none: at any time"""
    tries: Optional[int] = None
    """how often it may fail; none: as often as there is time for"""
    retry_minutes: Optional[int] = None
    """how long after a failure it is run again; none: as long as the flow waits for any"""
    mark: Optional[str] = None
    """what each run of it is sent, unread"""


class Plan(Message):
    """The pipelines to run for a date. The flow runs them one at a time, each once those before it are done, and
    tries again what failed or wasn't ready, until the plan closes."""

    steps: list[PlanStep]
    """the pipelines, each after those it follows"""
    closes_at: AwareDatetime
    """when nothing is tried again any more"""


class PlanAnswer(Message):
    """A plan, or when it can be read: a night has none while its games are on."""

    said: str
    """what was found, in words, for the logs"""
    plan: Optional[Plan] = None
    """none: not yet"""
    until: Optional[AwareDatetime] = None
    """when it can be read, if that is known"""


class RunPipeline(Message):
    """Run one pipeline of a plan now."""

    pipeline: str
    """which one"""
    mark: Optional[str] = None
    """its step's mark"""


class RunAnswer(Message):
    """How one run went, and what follows from it. When to try again is the flow's to say. A time stands here only
    where the source has one."""

    outcome: Outcome
    """how it went"""
    said: str
    """what it did or found, in words, for the logs"""
    until: Optional[AwareDatetime] = None
    """beside `not_ready`: when the source has it. Beside `done`: it stored what there was, and more is expected
    then. Never beside the others: a failure has no time of its own"""
    reprice: bool = False
    """what the pricing engine reads has moved: it is poked"""
    timed: list[Timer] = []
    """the times this sets for other objects"""
    came_in: Optional[CameIn] = None
    """what the backend is told: that the schedule moved; none: nothing of that kind"""
    then: list[PlanStep] = []
    """pipelines that what it stored calls for: they join the plan"""

    @model_validator(mode="after")
    def _only_a_source_has_a_time(self) -> Self:
        if self.until is not None and self.outcome in ("failed", "busy"):
            raise ValueError(f"when to try again after `{self.outcome}` is the flow's to say")
        return self


class PlanStepResp(BaseResponse):
    """The envelope around a plan."""

    data: Optional[PlanAnswer] = None


class RunStepResp(BaseResponse):
    """The envelope around a run's answer."""

    data: Optional[RunAnswer] = None


# ------------------------------- what an object is told ------------------------------- #


class NightState(Message):
    """Where a game night stands, as live stats has it. It is a state and not a change: gofer's clock
    sends it on until it is taken, and again when it reads differently, and a repeat changes nothing."""

    night: date
    """which night, an Eastern date"""
    final: bool
    """every game of the night is final and its final box score is stored"""
    lines_at: Optional[AwareDatetime] = None
    """when a final box score's lines last went into the game log, which the pricing engine reads"""


class Poke(Message):
    """Something the pricing engine reads has changed: it prices again."""

    why: str
    """what changed, for the logs"""


class StartPlan(Message):
    """Run a plan from the beginning now, also when it has closed: a backfill is asked for as often as it is wanted."""

    why: str
    """who or what asks, for the logs"""


class Taken(Message):
    """What an object answers something it is told."""

    due_at: Optional[AwareDatetime] = None
    """when it acts on it; none when it had nothing to do about it"""


NIGHT_STATE = Command("Night", "state", NightState, Taken,
                      "Where the night stands: once it is final its post-game pipelines start, and each new final box "
                      "score has the engine price again. Sent by gofer's clock from each live-stats answer.")
SOURCE_TICK = Command("Source", "tick", Tick, Taken,
                      "Read the source now, and pass on what has changed since it was last passed on. The key is the "
                      "source's name. Sent by gofer's clock.")
ENGINE_POKE = Command("Engine", "poke", Poke, Taken,
                      "Have the pricing engine read its tables again, two seconds from now: pokes that close together "
                      "are one run. The key is `nba`.")

PLAN_START = Command("Plan", "start", StartPlan, Taken,
                     "Run a plan from the beginning now. The key is the list's name and the date, `backfill/2026-12-20`. Sent "
                     "by this service for a night somebody wants to have again.")

# Every message an object is sent from outside the flows service, for the contract.
COMMANDS: tuple[Command, ...] = (NIGHT_STATE, SOURCE_TICK, ENGINE_POKE, PLAN_START)
