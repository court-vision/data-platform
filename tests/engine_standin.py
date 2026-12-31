"""
A stand-in for the pricing engine (the features service) in this repository's tests.

The engine prices every player: the morning pipeline, the analyst and the projections editor's
preview ask it for the live projection (services.clients.engine_client), the cv-projection pipeline and the
editor's page for the preseason one. It is Rust, lives in the features repository, and its
arithmetic is tested there, on whole mornings and leagues with the answers recorded. The tests here
are about this platform's side: when a morning may be built, what is asked, how the answer is
stored, and what a run does when the engine can't answer.

Those tests still read real rows off a real database, so the stand-in answers from the same facts
(`tests.season_facts`, a plain reading of them). What it does with them is deliberately plain, and is no model of anything: it is
here to be read at a glance and to move when a fact it was given moves. Never copy a rule of the
engine's into it; a test that needs one belongs in features.

- **A game ahead**: 0 while he is known to be out of it, else `CHANCE`.
- **His minutes**: the mean of what he has played and what was projected for him. A season note's
  own while its role part holds: through its date, or for as long as the teammate it depends on is
  known to be out.
- **His line**: what he does a minute, times those minutes. No teammate's absence moves anybody.
- **The chance behind a status**: the share of its games that were played, whoever they were.
- **The preseason projection**: his last season as it was, halfway to ESPN's line by the share the
  request gives it, and his adjustment over that. It is answered from the request alone, which
  carries every fact with it.

It is a `tests.features_fakes.StandIn`: its answers go back as bytes and the real client reads
them, so one that is not what the contract says is refused as the engine's would be. A test that
wants the engine away sets `down`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from itertools import groupby
from typing import Callable, Iterable, Mapping, NamedTuple, Optional, Sequence

from typestry import Route, features

from db.base import db
from services.clients.engine_client import ANALYST, RECENT_GAMES
from services.facts.projection_shapes import LINE_KEYS, RATE_KEYS
from services.facts.status_refit import table_exists
from tests.features_fakes import StandIn
from tests.season_facts import (
    IN_FORCE,
    Absence,
    Facts,
    Note,
    Standing,
    analyst_notes,
    load_facts,
    sent_note,
    stands,
)

VERSION = "standin-1"
CHANCE = 0.9                    # that he plays a game nothing is known to keep him out of
REGULAR_MINUTES = 20.0          # who is listed as one of his team's regulars
# What a note's usage, or an adjustment's, multiplies: the stats a bigger part in the offense adds to
OFFENSE = frozenset({"pts", "ast", "tov", "fgm", "fga", "fg3m", "fg3a", "ftm", "fta"})
SEASON_GAMES = 82.0


def _iso(value: Optional[date]) -> Optional[str]:
    return value.isoformat() if value else None


# ---- the live projection ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Season:
    """One player's season so far."""

    team: str
    played: tuple[float, ...]                   # his minutes, oldest game first
    missed: int                                 # his team's games since his last one
    projected: Optional[float]                  # the minutes the preseason projection gives him
    rates: Mapping[str, float]                  # what he does a minute

    @property
    def usual(self) -> float:
        known = ([sum(self.played) / len(self.played)] if self.played else []) + (
            [self.projected] if self.projected is not None else [])
        return sum(known) / len(known)


class Game(NamedTuple):
    """One of his team's games ahead, as a run of the timeline says of each game in it."""

    chance: float
    minutes: float
    usage: float


def seasons(inputs: Facts) -> dict[int, Season]:
    """Everybody the morning projects: whoever has played, then whoever was projected and has not."""
    teams, lines = inputs.teams, inputs.lines
    out: dict[int, Season] = {}
    for pid in dict.fromkeys([line.player_id for line in lines] + list(inputs.priors)):
        if pid not in teams:
            continue
        his = [line for line in lines if line.player_id == pid]
        last = his[-1].game_date if his else date.min
        prior = inputs.priors.get(pid)
        minutes = sum(line.minutes for line in his)
        rates = {k: v / prior.minutes for k, v in prior.per_game.items()} if prior is not None else {
            k: sum(line.stats[k] for line in his) / minutes for k in LINE_KEYS}
        out[pid] = Season(
            team=teams[pid], played=tuple(line.minutes for line in his),
            missed=len({line.game_id for line in lines if line.team == teams[pid] and line.game_date > last}),
            projected=prior.minutes if prior is not None else None, rates=rates,
        )
    return out


def _out(known: Optional[Absence], day: date, first: bool) -> bool:
    return known is not None and (
        known.out_for_season or (known.out_next and first)
        or (known.return_date is not None and day < known.return_date))


def games_of(pid: int, league: Mapping[int, Season], inputs: Facts) -> list[tuple[date, Game]]:
    """Each game his team has left, as he is projected to play it."""
    days = inputs.ahead.get(league[pid].team, [])
    note = _role_note(pid, inputs)
    mate = note.depends_on if note is not None else None
    still_out, games = True, []
    for i, day in enumerate(days):
        if mate in league and not _out(inputs.known.get(mate), day, i == 0):
            still_out = False
        holds = note is not None and still_out and (note.until_date is None or day <= note.until_date)
        minutes = note.minutes if holds and note.minutes is not None else league[pid].usual
        usage = note.usage if holds and note.usage is not None else 1.0
        chance = 0.0 if _out(inputs.known.get(pid), day, i == 0) else CHANCE
        games.append((day, Game(chance, round(minutes, 1), usage)))
    return games


def _role_note(pid: int, inputs: Facts) -> Optional[Note]:
    note = inputs.notes.get(pid)
    return note if note is not None and inputs.standings[pid].role else None


def timeline(games: Iterable[tuple[date, Game]]) -> list[list]:
    """The games as the engine stores them: runs of alike ones, as [first day, last day, games, chance,
    minutes, usage]."""
    runs = []
    for alike, run in groupby(games, key=lambda game: game[1]):
        days = [day for day, _game in run]
        runs.append([days[0].isoformat(), days[-1].isoformat(), len(days), *alike])
    return runs


def expand(runs: Iterable[Sequence], days: Sequence[date]) -> list[Game]:
    """A stored timeline as one `Game` for each of the team's `days`."""
    return [
        next(Game(*run[3:6]) for run in runs if run[0] <= day.isoformat() <= run[1])
        for day in days
    ]


def _side(pid: int, league: Mapping[int, Season], inputs: Facts) -> Optional[dict]:
    """One player's projection: his line in a game he plays, the games he is expected to play, and the
    runs of the ones ahead. None for a player nobody projects."""
    if pid not in league:
        return None
    ahead = games_of(pid, league, inputs)
    playing = sum(game.chance for _day, game in ahead)
    # a player who plays none of them keeps the line he would play
    of = (lambda pick: sum(game.chance * pick(game) for _day, game in ahead) / playing) if playing else None
    minutes = of(lambda game: game.minutes) if of else league[pid].usual
    offense = of(lambda game: game.minutes * game.usage) if of else minutes
    line = {k: round(rate * (offense if k in OFFENSE else minutes), 2) for k, rate in league[pid].rates.items()}
    return {"line": {**line, "min": round(minutes, 2)}, "games": playing, "timeline": timeline(ahead)}


def _parts(pid: int, league: Mapping[int, Season], inputs: Facts) -> dict:
    """What the stored row keeps for the reasons shown later: the facts, and the notes it was read from."""
    his, ahead = league[pid], games_of(pid, league, inputs)
    known, note, role = inputs.known.get(pid), inputs.notes.get(pid), _role_note(pid, inputs)
    parts: dict = {
        "games_played": len(his.played), "season_minutes": sum(his.played) / len(his.played) if his.played else None,
        "recent_minutes": None, "prior_minutes": his.projected, "prior_games": None, "missing_so_far": None,
        "missing_ahead": None, "slope": None, "streak": his.missed, "not_yet_played": not his.played,
        "team_games_left": len(ahead),
    }
    if known is not None:
        parts["known"] = {"out_next": known.out_next, "out_for_season": known.out_for_season,
                          "return_date": _iso(known.return_date)}
        if note is not None and inputs.standings[pid].games:
            parts["known"]["note"] = note.id
    if role is not None:
        plain = Game(0.0, round(his.usual, 1), 1.0)
        covers = [day for day, game in ahead if game[1:] != plain[1:]]
        parts["note"] = {
            "id": role.id, "kind": role.kind, "minutes": role.minutes, "usage": role.usage,
            "until": _iso(role.until_date), "depends_on": role.depends_on, "games": float(len(covers)),
            "through": _iso(covers[-1]) if covers else None,
        }
    return parts


def _build(inputs: Facts, analyst: int, version: str) -> dict:
    """One build of the morning, on the notes `inputs` carries."""
    league = seasons(inputs)
    rows = []
    for pid, his in league.items():
        side = _side(pid, league, inputs)
        rows.append({
            "player": pid, "season": inputs.season, "source": "cv_live", "as_of_date": inputs.as_of.isoformat(),
            **side["line"], "projected_gp": round(side["games"]),
            "raw": {
                "version": version, "games": round(side["games"], 2), "team": his.team,
                "rates": {k: round(rate, 5) for k, rate in his.rates.items()}, "timeline": side["timeline"],
                "parts": _parts(pid, league, inputs), "prior": inputs.prior_source,
            },
        })
    return {
        "rows": rows, "notes": len(inputs.notes),
        "notes_in_force": sum(1 for found in inputs.standings.values() if found.state == IN_FORCE),
        "analyst_notes": analyst, "known_absences": len(inputs.known),
    }


def with_analyst_notes(inputs: Facts) -> tuple[Facts, int]:
    """`inputs` with the analyst's live notes under the ones written by hand, and how many are read: the
    analyst's says nothing of a player whose own note is in force."""
    owned = {pid for pid, found in inputs.standings.items() if found.state == IN_FORCE}
    analyst = {pid: note for pid, note in analyst_notes(inputs.season).items() if pid not in owned}
    return inputs.on({**inputs.notes, **analyst}), len(analyst)


def _status_table() -> Optional[int]:
    """The chance-by-status table in use as the morning is built: every row names the one it read."""
    if not table_exists():
        return None
    row = db.execute_sql("SELECT id FROM nba.status_chances WHERE adopted ORDER BY id DESC LIMIT 1").fetchone()
    return row[0] if row else None


def _reading(inputs: Facts) -> dict:
    """The season as it is read, before any note: what the analyst's screen is made from."""
    league = seasons(inputs)
    regulars: dict[str, list[dict]] = {}
    for pid, his in sorted(league.items(), key=lambda entry: entry[1].missed):
        if his.usual >= REGULAR_MINUTES:
            regulars.setdefault(his.team, []).append({
                "player_id": pid, "usual_minutes": his.usual, "missed_in_a_row": his.missed,
                "not_yet_played": not his.played})
    return {
        "players": [
            {"player_id": pid, "team": his.team, "games_played": len(his.played), "usual_minutes": his.usual,
             "last_minutes": list(his.played[-RECENT_GAMES:]), "missed_in_a_row": his.missed,
             "not_yet_played": not his.played}
            for pid, his in league.items()
        ],
        "regulars": regulars,
        "games_left": {team: len(days) for team, days in inputs.ahead.items()},
    }


def _inputs(inputs: Facts) -> dict:
    """What the builds read, as the engine hands it over to be stored. The document is the
    engine's own and nothing here reads inside it, so a few of its fields stand for it all."""
    return {
        "format": 1, "season": inputs.season, "as_of": inputs.as_of.isoformat(),
        "lines": [[l.player_id, l.team, l.game_id, l.game_date.isoformat(), l.minutes] for l in inputs.lines],
        "notes": [{"player_id": pid, "minutes": note.minutes} for pid, note in sorted(inputs.notes.items())],
    }


def morning_answer(body: dict) -> dict:
    """`POST /v1/morning`."""
    inputs, table = load_facts(body["season"], date.fromisoformat(body["as_of"])), _status_table()
    version = f"{VERSION}+status-{'fixed' if table is None else table}"
    answer = {
        "season": inputs.season, "as_of": inputs.as_of.isoformat(), "version": version, "coefficients": VERSION,
        "read": {
            "lines": len(inputs.lines), "newest_line": _iso(inputs.lines[-1].game_date) if inputs.lines else None, "projected": len(inputs.priors),
            "prior": inputs.prior_source, "statuses": 0, "status_table": table,
            "teams_ahead": sum(1 for days in inputs.ahead.values() if days),
        },
        "builds": {
            kind: _build(*(with_analyst_notes(inputs) if kind == ANALYST else (inputs, 0)), version)
            for kind in body["notes"]
        },
        "read_ms": 0.0, "build_ms": 0.0,
    }
    # as the engine does: only when asked, so an answer nobody asked it of is the one it was
    if body.get("reading"):
        answer["reading"] = _reading(inputs)
    if body.get("inputs"):
        answer["inputs"] = _inputs(inputs)
    return answer


def try_answer(body: dict, inputs: Optional[Facts] = None) -> dict:
    """`POST /v1/morning/try`: on the morning the tables hold, or on `inputs` for a test that has no
    tables."""
    as_of, player_id, sent = date.fromisoformat(body["as_of"]), body["player_id"], body.get("note")
    if inputs is None:
        inputs = load_facts(body["season"], as_of)
        if body.get("analyst_notes"):
            inputs, _read = with_analyst_notes(inputs)
    notes = {pid: note for pid, note in inputs.notes.items() if pid != player_id}
    if sent is not None:
        notes[player_id] = sent_note(player_id, sent)
    tried = inputs.on(notes)
    league = seasons(inputs)
    found = tried.standings.get(player_id)
    return {
        "player_id": player_id, "as_of": as_of.isoformat(),
        "before": _side(player_id, league, inputs), "after": _side(player_id, league, tried),
        "standing": _said(found) if found is not None else None,
        "read_ms": 0.0, "build_ms": 0.0,
    }


def _said(found: Standing) -> dict:
    return {"state": found.state, "games": found.games, "role": found.role, "reasons": list(found.reasons)}


def standing_answer(body: dict, inputs: Optional[Facts] = None) -> dict:
    """`POST /v1/notes/standing`: how each note sent stands, in the order they were sent."""
    as_of = date.fromisoformat(body["as_of"])
    played = (inputs or load_facts(body["season"], as_of)).last_played
    return {"as_of": as_of.isoformat(), "standings": [
        _said(stands(sent_note(asked["player_id"], asked["note"]), as_of, played)) for asked in body["notes"]]}


def status_fit_answer(body: dict) -> dict:
    """`POST /v1/status/fit`: of each status, the share who played. Everybody is a regular, and the fit is
    always the better of the two: a test that wants one the held-out check refuses sets `edit`."""
    seen: dict[str, list[bool]] = {}
    for sample in body["samples"]:
        seen.setdefault(sample["status"], []).append(sample["played"])
    return {
        "chances": {"regular": {status: round(sum(played) / len(played), 4) for status, played in seen.items()},
                    "other": {}},
        "samples": {"regular": {status: {"players": len(played), "played": sum(played)}
                                for status, played in seen.items()}, "other": {}},
        "test_players": len(body["samples"]) // 3, "brier_fixed": 0.3, "brier_fitted": 0.2, "adopted": bool(seen),
    }


# ---- the preseason projection ----------------------------------------------------------------------


def _stage(minutes: float, games: float, per_game: Mapping[str, float], dd_rate: float = 0.0,
           td_rate: float = 0.0) -> dict:
    return {"minutes": minutes, "games": games, "per_game": dict(per_game), "dd_rate": dd_rate, "td_rate": td_rate}


def _last_season(row: dict) -> dict:
    gp, totals = row["gp"], row["totals"]
    return _stage(row["minutes"] / gp, float(gp), {k: totals[k] / gp for k in RATE_KEYS},
                  totals["dd2"] / gp, totals["td3"] / gp)


def _toward(stage: dict, espn: dict, weight: float) -> dict:
    """`stage` moved toward ESPN's line by its weight, in whatever ESPN projects."""
    def mix(ours: float, theirs: Optional[float]) -> float:
        return ours if theirs is None else (1 - weight) * ours + weight * theirs

    return {
        **stage, "minutes": mix(stage["minutes"], espn["minutes"]), "games": mix(stage["games"], espn["games"]),
        "per_game": {k: mix(v, espn["per_game"].get(k)) for k, v in stage["per_game"].items()},
    }


def _adjusted(stage: dict, change: dict) -> dict:
    minutes = change["minutes"] if change["minutes"] is not None else stage["minutes"]
    games = change["games"] if change["games"] is not None else stage["games"]
    if change["games_available"] is not None:
        games = min(games, change["games_available"])
    more, usage = minutes / stage["minutes"], change["usage"] or 1.0
    per_game = {k: v * more * (usage if k in OFFENSE else 1.0) * change["rates"].get(k, 1.0)
                for k, v in stage["per_game"].items()}
    return {**stage, "minutes": minutes, "games": games, "per_game": per_game}


def preseason_answer(body: dict) -> dict:
    """`POST /v1/preseason`, from the request alone: every rostered player's stages, and who is skipped."""
    history: dict[int, list[dict]] = {}
    for row in sorted(body["history"], key=lambda row: row["season"]):
        if row["season"] >= body["target"] - 3:
            history.setdefault(row["player_id"], []).append(row)
    espn = {line["player_id"]: line for line in body["espn"]}
    changes = {change["player_id"]: change for change in body["adjustments"]}
    fitted, players, skipped = body["coefficients"], [], []
    for pid in body["roster"]:
        his, theirs, change = history.get(pid), espn.get(pid), changes.get(pid)
        if his:
            statistical, weight = _last_season(his[-1]), fitted["espn_weight"] if theirs else 0.0
            blended = _toward(statistical, theirs, weight) if theirs else statistical
        elif theirs:
            statistical, weight = None, 1.0
            games = theirs["games"] if theirs["games"] is not None else fitted["rookie_gp_mean"] * SEASON_GAMES
            blended = _stage(theirs["minutes"], games, {k: theirs["per_game"][k] for k in LINE_KEYS})
        else:
            skipped.append(pid)
            continue
        age = his[-1]["age"] if his else None
        players.append({
            "player_id": pid, "statistical": statistical, "blended": blended,
            "final": _adjusted(blended, change) if change else blended,
            "age": age + 1 if age is not None else None, "seasons": [row["season"] for row in his] if his else None,
            "espn_weight": weight, "adjustment_id": change["id"] if change else None,
        })
    return {"target": body["target"], "version": fitted["version"], "players": players, "skipped": skipped, "ms": 0.0}


class PlainEngine(StandIn):
    """An engine client whose service is this file: the live projection worked out plainly on the test
    database, the preseason one on whatever a request carries."""

    def __init__(self):
        super().__init__()
        # a test's change to each answer before it is sent (and whatever else it does meanwhile)
        self.edit: Optional[Callable[[dict], dict]] = None
        # for a test with no tables: the morning a note is tried on, given the question
        self.morning_for: Optional[Callable[[dict], Facts]] = None

    def answer(self, route: Route, body: dict) -> dict:
        if route is features.MORNING:
            answer = morning_answer(body)
        elif route is features.PRESEASON:
            answer = preseason_answer(body)
        elif route is features.NOTES_STANDING:
            answer = standing_answer(body, self.morning_for(body) if self.morning_for else None)
        elif route is features.STATUS_FIT:
            answer = status_fit_answer(body)
        else:
            assert route is features.MORNING_TRY, route.name
            answer = try_answer(body, self.morning_for(body) if self.morning_for else None)
        return self.edit(answer) if self.edit is not None else answer

    def _bodies(self, route: Route) -> list[dict]:
        return [body for path, body in self.asked if path == route.path]

    def mornings(self) -> list[list[str]]:
        """The builds each `morning` question asked for, in order."""
        return [body["notes"] for body in self._bodies(features.MORNING)]

    def readings(self) -> list[bool]:
        """Whether each `morning` question asked for the season as the model reads it, in order."""
        return [body.get("reading", False) for body in self._bodies(features.MORNING)]

    def tries(self) -> list[dict]:
        """Each `try` question asked, in order."""
        return self._bodies(features.MORNING_TRY)

    def notes_asked(self) -> list[dict]:
        """Each question of how some notes stand, in order."""
        return self._bodies(features.NOTES_STANDING)

    def fits_asked(self) -> list[dict]:
        """Each question of a fit of the chance behind a status, in order."""
        return self._bodies(features.STATUS_FIT)

    def preseasons(self) -> list[dict]:
        """Each preseason question asked, in order."""
        return self._bodies(features.PRESEASON)


def install(monkeypatch) -> PlainEngine:
    """Make every engine client built from the settings (the pipelines', the editor's) the
    stand-in, and return it."""
    from api.v1 import projections as projections_api
    from pipelines import analyst, cv_projection, live_projection

    engine = PlainEngine()
    for module in (live_projection, analyst, cv_projection, projections_api):
        monkeypatch.setattr(module, "engine_client_from_settings", lambda *_args, **_kwargs: engine)
    return engine
