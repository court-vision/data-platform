"""
The NBA's play-by-play actions, in Court Vision's words.

The feed says what happened in codes and capitals: "A. Davis alley-oop DUNK (2 PTS)
(A. Dybantsa 1 AST)". A play is shown in more than one place (Scout's game sheet
now, a terminal or a team's own feed later), so the wording is done once, here,
and stored: `words` is what he did, without his name, and `note` what goes beside
it, such as his points so far and the assist.

An action the feed gains tomorrow still comes through: a kind this does not know
keeps the league's own description, without the name in front of it.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Iterable, Mapping, Optional

# A play as it is kept, and as a screen gets it: GamePlay in schemas/live_plays.py. The frontend puts a pushed
# play among those of the backend's GamePlay (layPlays in its src/lib/game-plays.ts), both by their generated
# types, so a field one side lacks fails its typecheck.
PLAY_FIELDS = (
    "play_id", "position", "period", "clock", "kind", "team", "player_id", "player",
    "words", "note", "made", "points", "home_score", "away_score", "players", "happened_at",
)

POINTS = {"2pt": 2, "3pt": 3, "freethrow": 1, "heave": 3}

_SHOTS = {"jump shot": "jumper", "hook": "hook shot"}
_SPELLED = {"pullup": "pull-up", "step back": "step-back", "out-of-bounds": "out of bounds"}
_FEET = re.compile(r"\b(\d+)'")
_COUNT = re.compile(r"\((\d+) (STL|BLK)\)")
_TIPPED = re.compile(r"Jump Ball (.+? vs\. .+?):")


def plays_from_actions(actions: Iterable[Mapping[str, Any]]) -> list[dict]:
    """Every action as a play, in the game's order."""
    plays = [play for play in map(play_from_action, actions) if play is not None]
    return sorted(plays, key=lambda play: play["position"])


def game_over(plays: Iterable[Mapping[str, Any]]) -> bool:
    """Whether the feed has said that the game ended."""
    return any(play["kind"] == "game" and play["words"] == _FINAL for play in plays)


def play_from_action(action: Mapping[str, Any]) -> Optional[dict]:
    """One action as a play; None for one with no number or place, which could be neither named nor put in order."""
    if not action.get("actionNumber") or not action.get("orderNumber"):
        return None
    kind = str(action.get("actionType") or "").lower()
    shot = kind in POINTS
    made = action.get("shotResult") == "Made" if shot else None
    # A team's play has no player, or player 0
    player_id = action.get("personId") or None
    words, note = _WORDS.get(kind, _other)(action)
    return {
        "play_id": int(action["actionNumber"]),
        "position": int(action["orderNumber"]),
        "period": int(action.get("period") or 0),
        "clock": action.get("clock") or "",
        "kind": kind,
        "team": action.get("teamTricode") or None,
        "player_id": player_id,
        "player": (action.get("playerNameI") or None) if player_id else None,
        "words": words,
        "note": note or None,
        "made": made,
        "points": POINTS[kind] if made else 0,
        "home_score": int(action.get("scoreHome") or 0),
        "away_score": int(action.get("scoreAway") or 0),
        "players": [int(pid) for pid in action.get("personIdsFilter") or [] if pid],
        "happened_at": _stamp(action.get("timeActual")),
    }


# ---- the words ---------------------------------------------------------------------------


def _said(action: Mapping[str, Any], key: str) -> str:
    """One of the feed's codes, in lower case and spelled as a reader would."""
    said = str(action.get(key) or "").strip().lower()
    for code, spelled in _SPELLED.items():
        said = said.replace(code, spelled)
    return said


def _join(*parts: Any, by: str = " ") -> str:
    return by.join(str(part) for part in parts if part)


def _total(action: Mapping[str, Any], key: str, unit: str) -> str:
    total = action.get(key)
    return f"{total} {unit}" if total else ""


def _shot(action: Mapping[str, Any]) -> tuple[str, str]:
    kind = _said(action, "subType")
    shot = "three" if action["actionType"] == "3pt" else _SHOTS.get(kind, kind or "shot")
    feet = _FEET.search(str(action.get("description") or ""))
    made = action.get("shotResult") == "Made"
    words = _join("makes" if made else "misses", feet and f"{feet[1]}-ft", _said(action, "descriptor"), shot)
    assist = action.get("assistPlayerNameInitial")
    return words, _join(_total(action, "pointsTotal", "pts"), assist and f"{assist} assist", by=", ") if made else ""


def _heave(action: Mapping[str, Any]) -> tuple[str, str]:
    feet = action.get("shotDistance")
    return _join("makes" if action.get("shotResult") == "Made" else "misses", feet and f"{round(feet)}-ft", "heave"), ""


def _free_throw(action: Mapping[str, Any]) -> tuple[str, str]:
    made, which = action.get("shotResult") == "Made", _said(action, "subType")
    words = _join("makes" if made else "misses", _said(action, "descriptor"), "free throw", which != "1 of 1" and which)
    return words, _total(action, "pointsTotal", "pts") if made else ""


def _rebound(action: Mapping[str, Any]) -> tuple[str, str]:
    return _join(not action.get("personId") and "team", _said(action, "subType"), "rebound"), _total(
        action, "reboundTotal", "reb")


def _counted(word: str):
    def words(action: Mapping[str, Any]) -> tuple[str, str]:
        count = _COUNT.search(str(action.get("description") or ""))
        return word, count[0].strip("()").lower() if count else ""
    return words


def _turnover(action: Mapping[str, Any]) -> tuple[str, str]:
    why = _join(_said(action, "descriptor"), _said(action, "subType"))
    return _join(_join(not action.get("personId") and "team", "turnover"), why, by=", "), _total(
        action, "turnoverTotal", "tov")


def _foul(action: Mapping[str, Any]) -> tuple[str, str]:
    kind, how = _said(action, "subType"), _said(action, "descriptor")
    if kind == "personal" and how:
        words = f"{how} foul"
    else:
        words = _join(_join(kind, "foul"), how != kind and how, by=", ")
    drew = action.get("foulDrawnPlayerName")
    return words, _join(_total(action, "foulPersonalTotal", "pf") if kind != "technical" else "",
                        drew and f"drawn by {drew}", by=", ")


def _violation(action: Mapping[str, Any]) -> tuple[str, str]:
    return _join(_said(action, "subType"), "violation"), ""


def _substitution(action: Mapping[str, Any]) -> tuple[str, str]:
    return "checks in" if _said(action, "subType") == "in" else "checks out", ""


def _timeout(action: Mapping[str, Any]) -> tuple[str, str]:
    return {"challenge": "coach's challenge", "official": "official timeout"}.get(_said(action, "subType"), "timeout"), ""


def _jump_ball(action: Mapping[str, Any]) -> tuple[str, str]:
    tipped = _TIPPED.search(str(action.get("description") or ""))
    return "gets the tip" if action.get("personId") else "jump ball", tipped[1] if tipped else ""


_FINAL = "final"
_ORDINALS = {1: "1st", 2: "2nd", 3: "3rd"}


def period_name(period: int) -> str:
    """"the 2nd quarter", "overtime", "the 2nd overtime"."""
    if period == 5:
        return "overtime"
    number, name = (period - 4, "overtime") if period > 4 else (period, "quarter")
    return f"the {_ORDINALS.get(number, f'{number}th')} {name}"


def _period(action: Mapping[str, Any]) -> tuple[str, str]:
    return f"{_said(action, 'subType') or 'end'} of {period_name(int(action.get('period') or 0))}", ""


def _game(action: Mapping[str, Any]) -> tuple[str, str]:
    return _FINAL if _said(action, "subType") == "end" else _other(action)[0], ""


def _other(action: Mapping[str, Any]) -> tuple[str, str]:
    said = " ".join(str(action.get("description") or "").split())
    name = action.get("playerNameI")
    if name and said.startswith(name):
        said = said[len(name):].lstrip(" :")
    return said or _join(_said(action, "subType"), _said(action, "actionType")) or "play", ""


_WORDS = {
    "2pt": _shot,
    "3pt": _shot,
    "heave": _heave,
    "freethrow": _free_throw,
    "rebound": _rebound,
    "steal": _counted("steal"),
    "block": _counted("block"),
    "turnover": _turnover,
    "foul": _foul,
    "violation": _violation,
    "substitution": _substitution,
    "timeout": _timeout,
    "jumpball": _jump_ball,
    "period": _period,
    "game": _game,
}


def _stamp(value: Any) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")) if value else None
    except ValueError:
        return None
