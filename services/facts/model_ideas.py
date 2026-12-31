"""
Model ideas: what has been tried on the pricing model, for the dashboard's
/model/ideas page.

The engine owns all of it. An idea is tried by its replay of past seasons
(`replay try` in the features repo), held to the live model on one scoreboard,
and every run is kept in a log its build carries, the ones that lost too. So
this asks for the list each time and stores nothing: a new run is on the page
when the build that has it is live.
"""

from __future__ import annotations

from typing import Any, Optional

from typestry import features

from schemas.model_ideas import (
    ModelIdea,
    ModelIdeaEarlier,
    ModelIdeaGroup,
    ModelIdeaMark,
    ModelIdeaRun,
    ModelIdeas,
)
from services.clients.engine_client import EngineClient, TriedIdeas, engine_client_from_settings

# The smallest gain worth having, as the engine's scoreboard has it (`replay::report::MATTERS`).
# The earlier ideas were measured without the scoreboard and carry no word of their own
MATTERS = 0.0005


# A live part is tried by taking it away, so what the engine says of the model without it reads the
# other way round for the part
_TURNED = {
    "better": "worse", "maybe_better": "maybe_worse", "same": "same", "maybe_worse": "maybe_better", "worse": "better",
    "mixed": "mixed",
}


def _held(mark: features.BoardMark | features.GroupMark, live_part: bool) -> dict[str, Any]:
    """With the idea against without it, whichever of the two the engine calls the idea."""
    base, idea, gain, better, reads = mark["base"], mark["idea"], mark["gain"], mark["better"], mark["reads"]
    if live_part:
        base, idea, gain, better, reads = idea, base, -gain, mark["worse"], _TURNED[reads]
    return {"without": base, "with_it": idea, "gain": gain, "noise": mark["noise"], "better": better,
            "seasons": mark["seasons"], "reads": reads}


def mark(found: features.BoardMark, live_part: bool = False) -> ModelIdeaMark:
    return ModelIdeaMark(when=found["when"], figure=found["figure"], **_held(found, live_part))


def group(found: features.GroupMark, live_part: bool = False) -> ModelIdeaGroup:
    return ModelIdeaGroup(by=found["by"], key=found["key"], **_held(found, live_part))


def _run(run: features.IdeaRun, live: str, live_part: bool) -> ModelIdeaRun:
    return ModelIdeaRun(
        on=run["on"], current=run["model"] == live, seasons=run["seasons"], nights=run["nights"], lines=run["lines"],
        variants=run["variants"], values=run["values"], agreed=run["agreed"],
        verdict=_TURNED[run["verdict"]] if live_part else run["verdict"],
        board=[mark(m, live_part) for m in run["board"]],
        groups=[group(g, live_part) for g in run["groups"]],
    )


def from_engine(found: TriedIdeas) -> ModelIdeas:
    """The engine's list in the page's shape."""
    return ModelIdeas(
        model=found.model,
        ideas=[
            ModelIdea(
                id=idea["id"], name=idea["name"], why=idea["why"], kind=idea["kind"], since=idea["since"],
                aim=idea["aim"], needs=idea["needs"],
                runs=[_run(run, found.model, idea["kind"] == "live") for run in idea["runs"]],
            )
            for idea in found.ideas
        ],
        earlier=[
            ModelIdeaEarlier(**idea, helps=idea["low"] > 0 and idea["gain"] >= MATTERS) for idea in found.earlier
        ],
    )


def ask(client: Optional[EngineClient] = None) -> tuple[Optional[ModelIdeas], Optional[str]]:
    """The page, or why the engine has none to give."""
    found = (client or engine_client_from_settings()).experiments()
    return (from_engine(found), None) if found.available else (None, found.reason)
