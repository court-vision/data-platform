"""
Projected against actual (nba.night_lines and the sums beside them in
nba.model_scores), for the dashboard's Model page: the season night by night,
one night player by player, and one player night by night, in any stat, with
the steps each projection was built in.

The engine works all of it out when the night is scored (pipelines/model_score.py).
A step is what a part of the model does to a line: `usual` is his season so far,
and each one after it moves the line by what that part knows of the night. Which
ideas are behind a step is the engine's to say (services/model_ideas.py): a new
one names its step, so it is on the page when the build that has it is live.

Blocking DB: call the builders through `run_in_db_thread`. `live_ideas` asks the
engine, so call it before, with no connection held.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Iterable, Mapping, Optional, Sequence

from typestry import features

from core.settings import settings
from cv_core.db.models.nba import Player
from db.base import db
from db.models.nba import ModelScore, NightLine
from schemas.model_lines import (
    LineIdea,
    LineName,
    LineNight,
    LineNightDetail,
    LinePlayer,
    LinePlayerDetail,
    LinePlayerNight,
    LineSeason,
    LineStep,
    LineSteps,
)
from services.engine_client import FIGURES, EngineClient, engine_client_from_settings
from services.model_scores import FINDING_DAYS, Night, findings, new_weights, stored_nights

# A step's name on the page, and what it does in a line
STEPS: Mapping[features.LineStep, tuple[str, str]] = {
    "usual": ("His usual line", "His season so far and his preseason projection"),
    "recent": ("Last few games", "His newest games count for more"),
    "teammates": ("Teammates in or out", "More minutes when someone is out, fewer when he is back"),
    "back": ("First games back", "Fewer minutes after an absence"),
    "league": ("How the league is scoring", "Held to what players really do this season"),
    "note": ("A note on him", "Written by hand or by the analyst"),
    "opponent": ("The opponent", "What that team gives up, and home or away"),
}
# A refit in force: `...+fit-3`
_REFIT = re.compile(r"fit-(\d+)")
# What a piece of the model's version is called before its date: `near-2026-12-20`
_PIECE = re.compile(r"([a-z_]+)-")

# Each player once, on the team he was last projected with
NAMES_SQL = """
    SELECT DISTINCT ON (l.player_id) l.player_id, coalesce(p.name, l.player_id::text), l.team
    FROM nba.night_lines l LEFT JOIN nba.players p ON p.id = l.player_id
    WHERE l.season = %s
    ORDER BY l.player_id, l.game_date DESC
"""


def steps_of(keys: Sequence[str], ideas: Iterable[features.ListedIdea]) -> list[LineStep]:
    """The steps by name, each with the live ideas behind it, the newest first."""
    out = []
    for key in keys:
        name, what = next((words for step, words in STEPS.items() if step == key), (key, ""))
        behind = sorted((idea for idea in ideas if idea["step"] == key), key=lambda i: i["since"] or "", reverse=True)
        out.append(LineStep(key=key, name=name, what=what, ideas=[
            LineIdea(id=i["id"], name=i["name"], short=i["short"] or i["name"],
                     since=date.fromisoformat(i["since"]) if i["since"] else None) for i in behind]))
    return out


def changes(before: Optional[Night], night: Night, ideas: Sequence[features.ListedIdea]) -> list[str]:
    """What went live in the model between two nights, in words: the ideas adopted, a part whose
    numbers were fitted again, a refit of them all. A part that moves only the chance to play is left
    out, for no line has it. With no ideas to go by, a piece is called what the version calls it."""
    if before is None:
        return []
    out = []
    for piece in new_weights(before, night) or ():
        if refit := _REFIT.fullmatch(piece):
            out.append(f"Refit {refit[1]}")
            continue
        named = _PIECE.match(piece)
        behind = [i for i in ideas if named and i["part"] == named[1]]
        lines = [i for i in behind if i["step"] != "chance"]
        adopted = [i for i in lines if (i["since"] or "") >= before.game_date.isoformat()]
        if adopted:
            out.extend(i["short"] or i["name"] for i in adopted)
        elif lines:
            out.append(f"{lines[0]['short'] or lines[0]['name']}, fitted again")
        elif not behind:
            out.append(named[1] if named else piece)
    return out


def _steps(stored: Optional[features.NightSteps], keys: Sequence[str]) -> Optional[LineSteps]:
    """A night's steps, when they are the page's: a model that gained one has its past nights scored
    again (`?force=true`) before they are shown."""
    if stored is None or stored["steps"] != list(keys):
        return None
    return LineSteps(after=stored["said"], squared=stored["squared"])


def _stored_steps(season: str) -> dict[date, Optional[features.NightSteps]]:
    """What each scored night's lines were after each step, summed, oldest first."""
    M = ModelScore
    return dict(M.select(M.game_date, M.steps).where((M.season == season) & (M.days_ahead == 0))
                .order_by(M.game_date).tuples())


def _page_steps(steps: Mapping[date, Optional[features.NightSteps]]) -> list[str]:
    """The steps the page is read in: those of the newest night that has any."""
    for told in reversed(list(steps.values())):
        if told:
            return [*told["steps"]]
    return []


def _told_alike(season: str) -> set[date]:
    """The nights whose lines are stored in the page's steps. A player's own hold no names, so on another
    night they would be read under the wrong ones."""
    steps = _stored_steps(season)
    keys = _page_steps(steps)
    return {day for day, told in steps.items() if told and told["steps"] == keys}


def live_ideas(client: Optional[EngineClient] = None) -> list[features.ListedIdea]:
    """The ideas in the live model, as the engine's build has them; none when it does not answer, and
    the page has the steps without them."""
    return [idea for idea in (client or engine_client_from_settings()).experiments().ideas if idea["step"]]


def season(ideas: Sequence[features.ListedIdea]) -> Optional[LineSeason]:
    """Every scored night of the season, summed. None before the first."""
    label = settings.nba_season
    nights = stored_nights(label)
    if not nights:
        return None
    steps = _stored_steps(label)
    keys = _page_steps(steps)
    out = []
    for before, night in zip([None, *nights], nights):
        figures = [night.score.points, night.score.minutes, *(night.score.stats[key] for key in FIGURES[2:])]
        out.append(LineNight(
            game_date=night.game_date, lines=night.score.points.n, projected=[f.said for f in figures],
            actual=[f.had for f in figures], squared=[f.squared for f in figures],
            steps=_steps(steps.get(night.game_date), keys), changes=changes(before, night, ideas),
        ))
    names = [LineName(player_id=pid, name=name, team=team)
             for pid, name, team in db.execute_sql(NAMES_SQL, (label,)).fetchall()]
    return LineSeason(
        season=label, figures=list(FIGURES), steps=steps_of(keys, ideas), nights=out,
        players=sorted(names, key=lambda one: one.name), findings=findings(nights), finding_days=FINDING_DAYS,
    )


def night(game_date: date) -> Optional[LineNightDetail]:
    """Every player of one night. None for a night with no lines."""
    L = NightLine
    rows = list(L.select().where(L.game_date == game_date).order_by(L.player_id))
    if not rows:
        return None
    names = dict(Player.select(Player.id, Player.name).where(Player.id.in_([row.player_id for row in rows])).tuples())
    alike = game_date in _told_alike(rows[0].season)
    return LineNightDetail(game_date=game_date, players=[
        LinePlayer(player_id=row.player_id, name=names.get(row.player_id, str(row.player_id)), team=row.team,
                   chance=row.chance, projected=row.projected, actual=row.actual,
                   steps=row.steps if alike else None)
        for row in rows
    ])


def player(player_id: int) -> Optional[LinePlayerDetail]:
    """One player's nights this season. None for one with no line."""
    L = NightLine
    rows = list(L.select().where((L.player_id == player_id) & (L.season == settings.nba_season)).order_by(L.game_date))
    if not rows:
        return None
    him = Player.get_or_none(Player.id == player_id)
    alike = _told_alike(settings.nba_season)
    return LinePlayerDetail(
        player_id=player_id, name=him.name if him else str(player_id), team=rows[-1].team,
        nights=[LinePlayerNight(game_date=row.game_date, team=row.team, chance=row.chance, projected=row.projected,
                                actual=row.actual, steps=row.steps if row.game_date in alike else None)
                for row in rows],
    )
