"""
A stand-in for the pricing engine (the features service) in this repository's tests.

Since step 6a of "Facts in Python, processing in Rust" the morning pipeline, the analyst and the
projections editor's preview ask the engine for their numbers (services.engine_client), and since
step 6b the cv-projection pipeline and the editor's page ask it for the preseason projection. The
engine is Rust, lives in the features repository and is tested there, on mornings and leagues
the Python models priced. The tests here are about this platform's side: when a morning may be
built, what is asked, how the answer is stored, and what a run does when the engine can't answer.

So that those tests still read real rows off a real database, the stand-in answers the engine's
questions with the Python copy of the models. Since step 6c that copy is not part of the service:
it lives in `fits/`, for the offline coefficient fits, and this file is the one place the tests
of the service reach into it.

- A morning and a note tried on: the same reads (`load_inputs`), the same build
  (`fits.live_projection_rows`), written out in the engine's own answer shape and passed through
  the real client's parsing. Asked to, a morning also carries the season as the model reads it
  (`reading_answer`), which is what the analyst's screen is made from.
- The preseason projection: that question carries every fact with it, so it is answered from the
  request alone (`fits.projection_model`).

A test that wants the engine away sets `down`.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Callable, Optional

from fits.live_projection_model import LiveProjection, Morning, project
from fits.live_projection_rows import (
    build_rows,
    load_coefficients,
    morning_of,
    projection_version,
    with_analyst_notes,
    with_note,
)
from fits.projection_model import project_breakdown
from services.engine_client import ANALYST, MORNING_PATH, PRESEASON_PATH, RECENT_GAMES, TRY_PATH, EngineClient
from services.live_notes import Note
from services.live_projection_inputs import LiveInputs, load_inputs
from services.projection_shapes import Adjustment, Coefficients, EspnLine, HistoryRow, Projection


def _day(value: Optional[str]) -> Optional[date]:
    return date.fromisoformat(value) if value else None


def reading_answer(morning: Morning) -> dict:
    """The season as the model reads it, as the engine's answer carries it when asked to."""
    return {
        "players": [
            {
                "player_id": pid, "team": state.team, "games_played": state.n,
                "usual_minutes": state.established, "last_minutes": list(state.minutes[-RECENT_GAMES:]),
                "missed_in_a_row": state.streak, "not_yet_played": state.pre,
            }
            for pid, state in morning.players.items()
        ],
        "regulars": {
            team: [
                {"player_id": m.player_id, "usual_minutes": m.established, "missed_in_a_row": m.streak,
                 "not_yet_played": m.pre}
                for m in members
            ]
            for team, members in morning.rosters.items()
        },
        "games_left": {team: len(days) for team, days in morning.ahead.items()},
    }


def morning_answer(body: dict) -> dict:
    """`POST /v1/morning` as the engine answers it, built by the Python model."""
    season, as_of = body["season"], date.fromisoformat(body["as_of"])
    inputs = load_inputs(season, as_of)
    coeffs = load_coefficients()
    morning = morning_of(inputs, coeffs, as_of)
    builds = {}
    for kind in body["notes"]:
        noted, analyst = with_analyst_notes(inputs) if kind == ANALYST else (inputs, 0)
        rows = build_rows(noted, morning, coeffs, None)
        builds[kind] = {
            "rows": [
                {**{k: v for k, v in row.items() if k != "pipeline_run_id"}, "as_of_date": as_of.isoformat()}
                for row in rows
            ],
            "notes": len(noted.notes),
            "notes_in_force": sum(1 for found in noted.standings.values() if found.in_force),
            "analyst_notes": analyst,
            "known_absences": len(noted.known),
        }
    newest = inputs.newest_line
    answer = {
        "season": season,
        "as_of": as_of.isoformat(),
        "version": projection_version(coeffs, inputs.status_table),
        "coefficients": coeffs.version,
        "read": {
            "lines": len(inputs.lines),
            "newest_line": newest.isoformat() if newest else None,
            "projected": len(inputs.priors),
            "prior": inputs.prior_source,
            "statuses": len(inputs.statuses),
            "status_table": inputs.status_table,
            "teams_ahead": sum(1 for days in inputs.ahead.values() if days),
        },
        "builds": builds,
        "read_ms": 0.0,
        "build_ms": 0.0,
    }
    # as the engine does: only when asked, so an answer nobody asked it of is the one it was
    if body.get("reading"):
        answer["reading"] = reading_answer(morning)
    return answer


def _projections(inputs: LiveInputs) -> dict[int, LiveProjection]:
    coeffs = load_coefficients()
    return project(morning_of(inputs, coeffs), coeffs, inputs.known, inputs.role_notes, inputs.statuses)


def _side(projection: Optional[LiveProjection]) -> Optional[dict]:
    if projection is None:
        return None
    return {"line": projection.line(), "games": projection.games, "timeline": projection.timeline()}


def try_answer(body: dict, inputs: Optional[LiveInputs] = None) -> dict:
    """`POST /v1/morning/try` as the engine answers it, built by the Python model: on the
    morning the tables hold, or on `inputs` for a test that has no tables."""
    season, as_of, player_id = body["season"], date.fromisoformat(body["as_of"]), body["player_id"]
    if inputs is None:
        inputs = load_inputs(season, as_of)
        if body.get("analyst_notes"):
            inputs, _read = with_analyst_notes(inputs)
    sent = body.get("note")
    note = None
    if sent is not None:
        note = Note(
            id=0, player_id=player_id, kind="other", written=datetime.fromisoformat(sent["written"]),
            review_date=date.fromisoformat(sent["review_date"]), minutes=sent.get("minutes"),
            usage=sent.get("usage"), games=0 if sent.get("out_for_season") else None,
            return_date=_day(sent.get("return_date")), until_date=_day(sent.get("until_date")),
            depends_on=sent.get("depends_on"),
        )
    tried = with_note(inputs, player_id, note)
    before = _projections(inputs).get(player_id)
    after = _projections(tried).get(player_id) if before is not None else None
    found = tried.standings.get(player_id) if note is not None else None
    return {
        "player_id": player_id,
        "as_of": as_of.isoformat(),
        "before": _side(before),
        "after": _side(after),
        "standing": {"state": found.state, "games": found.games, "role": found.role, "reasons": list(found.reasons)}
        if found is not None else None,
        "read_ms": 0.0,
        "build_ms": 0.0,
    }


def _stage(projection: Projection) -> dict:
    return {
        "minutes": projection.minutes, "games": projection.games, "per_game": dict(projection.per_game),
        "dd_rate": projection.dd_rate, "td_rate": projection.td_rate,
    }


def preseason_answer(body: dict) -> dict:
    """`POST /v1/preseason` as the engine answers it, worked out by the Python model from the
    request alone: every rostered player's stages, the figures unrounded, and who is skipped."""
    history: dict[int, list[HistoryRow]] = {}
    for row in body["history"]:
        history.setdefault(row["player_id"], []).append(HistoryRow(
            player_id=row["player_id"], season=row["season"], gp=row["gp"], minutes=row["minutes"],
            totals=dict(row["totals"]), age=row["age"], from_year=row["from_year"],
        ))
    espn = {
        line["player_id"]: EspnLine(per_game=dict(line["per_game"]), minutes=line["minutes"], games=line["games"])
        for line in body["espn"]
    }
    adjustments = {
        sent["player_id"]: Adjustment(
            id=sent["id"], minutes=sent["minutes"], games=sent["games"], games_available=sent["games_available"],
            usage=sent["usage"], rates=dict(sent["rates"]),
        )
        for sent in body["adjustments"]
    }
    fitted = body["coefficients"]
    coeffs = Coefficients(
        curve=fitted["curve"], gp_beta=tuple(fitted["gp_beta"]), weights=tuple(fitted["weights"]),
        reg_minutes=fitted["reg_minutes"], reg_games=fitted["reg_games"], gp_mean=fitted["gp_mean"],
        gp_shrink=fitted["gp_shrink"], espn_weight=fitted["espn_weight"],
        rookie_gp_mean=fitted["rookie_gp_mean"], version=fitted["version"],
    )
    lines = project_breakdown(body["target"], history, espn, adjustments, body["roster"], coeffs)
    projected = {line.player_id for line in lines}
    return {
        "target": body["target"],
        "version": coeffs.version,
        "players": [
            {
                "player_id": line.player_id,
                "statistical": _stage(line.statistical) if line.statistical is not None else None,
                "blended": _stage(line.blended),
                "final": _stage(line.final),
                "age": line.final.components.get("age"),
                "seasons": line.final.components.get("seasons"),
                "espn_weight": line.final.components.get("espn_weight"),
                "adjustment_id": line.final.components.get("adjustment_id"),
            }
            for line in lines
        ],
        "skipped": sorted(set(body["roster"]) - projected),
        "ms": 0.0,
    }


class PythonEngine(EngineClient):
    """An engine client whose service is the Python live model on the test database, and the
    Python preseason model on whatever a request carries."""

    def __init__(self):
        super().__init__("http://engine.test", "standin-token")
        # every question asked, as (path, body)
        self.asked: list[tuple[str, dict]] = []
        # a reason: the service is away, and every question comes back unanswered with it
        self.down: Optional[str] = None
        # a test's change to each answer before it is sent (and whatever else it does meanwhile)
        self.edit: Optional[Callable[[dict], dict]] = None
        # for a test with no tables: the morning a note is tried on, given the question
        self.morning_for: Optional[Callable[[dict], LiveInputs]] = None

    def _post(self, path: str, body: dict, timeout: float, correlation_id: Optional[str]):
        # as the wire carries it: a body JSON can't hold fails here, as it would on the way out
        body = json.loads(json.dumps(body))
        self.asked.append((path, body))
        if self.down:
            return None, self.down, None, "the stand-in engine is down"
        if path == MORNING_PATH:
            answer = morning_answer(body)
        elif path == PRESEASON_PATH:
            answer = preseason_answer(body)
        else:
            assert path == TRY_PATH, path
            answer = try_answer(body, self.morning_for(body) if self.morning_for else None)
        if self.edit is not None:
            answer = self.edit(answer)
        # through JSON, as it would arrive: anything the wire can't carry fails here
        return json.loads(json.dumps(answer)), None, 200, None

    def mornings(self) -> list[list[str]]:
        """The builds each `morning` question asked for, in order."""
        return [body["notes"] for path, body in self.asked if path == MORNING_PATH]

    def readings(self) -> list[bool]:
        """Whether each `morning` question asked for the season as the model reads it, in order."""
        return [body.get("reading", False) for path, body in self.asked if path == MORNING_PATH]

    def tries(self) -> list[dict]:
        """Each `try` question asked, in order."""
        return [body for path, body in self.asked if path == TRY_PATH]

    def preseasons(self) -> list[dict]:
        """Each preseason question asked, in order."""
        return [body for path, body in self.asked if path == PRESEASON_PATH]


def install(monkeypatch) -> PythonEngine:
    """Make every engine client built from the settings (the pipelines', the editor's) the
    stand-in, and return it."""
    from api.v1 import projections as projections_api
    from pipelines import analyst, cv_projection, live_projection

    engine = PythonEngine()
    for module in (live_projection, analyst, cv_projection, projections_api):
        monkeypatch.setattr(module, "engine_client_from_settings", lambda *_args, **_kwargs: engine)
    return engine
