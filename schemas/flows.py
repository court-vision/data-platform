"""
The messages of the durable flows on Restate (Backboard row `restate-flows`) that run game nights: what
the flows service's Night, Morning and Calendar objects ask this service's step routes (api/v1/flows.py)
and what they answer, and what an object is told from outside (live stats' state of the night, and a poke
of the pricing engine).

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
from typing import Annotated, Literal, Optional

from pydantic import AwareDatetime, Field

from cv_core.flows import Command, Message, Words
from schemas.common import BaseResponse

# ------------------------------- objects and their times ------------------------------- #

type TimedObject = Annotated[
    Literal["Night", "Morning", "Calendar"],
    Field(description="An object of the flows service that this service gives a time."),
    Words({
        "Night": "one game night, by its date: the post-game pipelines",
        "Morning": "one day's rankings, by its date: the projection, the boards, the scores and the analyst",
        "Calendar": "a job of the calendar, by its name",
    }),
]

type CalendarJob = Annotated[
    Literal["day-turn", "data-quality", "preseason-market", "playoffs"],
    Field(description="A job that comes round on the calendar."),
    Words({
        "day-turn": "3:05 AM ET, once the fantasy day has turned: the engine prices the new day, and the day's "
                    "morning and night get their times",
        "data-quality": "7:00 AM ET: the morning check",
        "preseason-market": "11:00 UTC each day of the draft-prep window: ESPN's draft market, then our projection",
        "playoffs": "06:00 UTC each postseason morning: the bracket, then the postseason's box scores",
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


class Look(Message):
    """An object asks what there is to do now."""

    due_at: Optional[AwareDatetime] = None
    """when it was due: a look that comes late is for the moment it was set for"""
    night: Optional[NightMemory] = None
    """a Night's memory"""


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


class LookStepResp(BaseResponse):
    """The envelope around a look's answer."""

    data: Optional[LookAnswer] = None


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


class Taken(Message):
    """What an object answers something it is told."""

    due_at: Optional[AwareDatetime] = None
    """when it acts on it; none when it had nothing to do about it"""


NIGHT_STATE = Command("Night", "state", NightState, Taken,
                      "Where the night stands: once it is final its post-game pipelines start, and each new final box "
                      "score has the engine price again. Sent by gofer's clock from each live-stats answer.")
ENGINE_POKE = Command("Engine", "poke", Poke, Taken,
                      "Have the pricing engine read its tables again, two seconds from now: pokes that close together "
                      "are one run. The key is `nba`.")

# Every message an object is sent from outside the flows service, for the contract.
COMMANDS: tuple[Command, ...] = (NIGHT_STATE, ENGINE_POKE)
