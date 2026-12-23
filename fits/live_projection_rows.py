"""
The Python live model on a morning's stored facts: the coefficients it reads,
the season as it reads it, the analyst's notes laid under the ones written by
hand, and every player's projection as the row nba.player_projections stored
until step 6a of "Facts in Python, processing in Rust".

Since then the stored rows are the pricing engine's (pipelines/live_projection.py
asks it through services.engine_client), and since step 6c nothing that serves
a request or runs a pipeline builds any of this: the analyst, the last caller,
reads the season off the engine's own answer. It is kept, with the model it is
made from (fits/live_projection_model.py), for what holds that model to the
engine: the corpus the engine's parity test replays
(scripts/dump_engine_corpus.py), the seeded database its Postgres tests read
(scripts/engine_db_check.py), and the stand-in engine this repository's tests
run its pipelines on (tests/engine_standin.py).
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Optional

from cv_core.db.models.nba import ProjectionAdjustment
from cv_core.db.models.nba.projection_adjustments import SCOPE_ANALYST
from fits.live_projection_model import Coefficients, LiveProjection, Morning, Positions, build_morning, project
from services.live_notes import Note
from services.live_projection_inputs import LiveInputs, note_of, noted_inputs

COEFFICIENTS_PATH = Path(__file__).resolve().parent.parent / "static" / "live_projection_coefficients.json"
SOURCE = "cv_live"
RATE_DECIMALS = 5


@lru_cache(maxsize=1)
def load_coefficients(path: str = str(COEFFICIENTS_PATH)) -> Coefficients:
    """The fitted coefficients as committed here. The engine bundles its own copy of the file
    (features, `engine/coefficients/`): a refit is adopted by replacing both."""
    return Coefficients.from_json(json.loads(Path(path).read_text()))


def projection_version(coeffs: Coefficients, status_table: Optional[int]) -> str:
    """What a row's `raw.version` says it was built with: the coefficients, and the status table
    read (`+status-<its id>`, `+status-fixed` for the hand-set chances alone). The engine names
    its rows the same way."""
    return f"{coeffs.version}+status-{'fixed' if status_table is None else status_table}"


def morning_of(inputs: LiveInputs, coeffs: Coefficients, day: Optional[date] = None) -> Morning:
    """The season as the model reads it on `day` (the inputs' morning when not given),
    with each missing teammate's minutes weighed by position under `coeffs`."""
    return build_morning(
        inputs.lines, inputs.priors, inputs.ahead, day or inputs.as_of, teams=inputs.teams, ages=inputs.ages,
        positions=Positions(inputs.positions, coeffs.position_lift), finished=inputs.finished,
    )


def with_note(inputs: LiveInputs, player_id: int, note: Optional[Note]) -> LiveInputs:
    """`inputs` with one player's season note replaced by `note` (None: with none): how the
    model tries a note on."""
    notes = {pid: n for pid, n in inputs.notes.items() if pid != player_id}
    if note is not None:
        notes[player_id] = note
    return replace(inputs, **noted_inputs(inputs.known_before_notes, notes, inputs.as_of, inputs.last_played))


def with_analyst_notes(inputs: LiveInputs) -> tuple[LiveInputs, int]:
    """`inputs` with the analyst's live notes laid under the notes written by hand,
    and how many of the analyst's are read.

    A player with a note written by hand that is in force is read off that
    one alone: the owner's edits win. Where the owner's note has ended or is
    past its review date it says nothing this morning, and the analyst's is read.
    """
    owners = {pid for pid, found in inputs.standings.items() if found.in_force}
    analyst = {
        record.player_id: note_of(record)
        for record in ProjectionAdjustment.active_for(inputs.season, SCOPE_ANALYST)
        if record.player_id not in owners
    }
    merged = {**inputs.notes, **analyst}
    return replace(inputs, **noted_inputs(inputs.known_before_notes, merged, inputs.as_of, inputs.last_played)), len(analyst)


def row_of(p: LiveProjection, inputs: LiveInputs, coeffs: Coefficients, run_id, source: str = SOURCE) -> dict:
    """One player's projection as his nba.player_projections row."""
    return {
        "player": p.player_id,
        "season": inputs.season,
        "source": source,
        "as_of_date": inputs.as_of,
        **p.line(),
        "projected_gp": int(round(p.games)),
        "raw": {
            "version": projection_version(coeffs, inputs.status_table),
            "games": round(p.games, 2),
            "team": p.team,
            "rates": {k: round(v, RATE_DECIMALS) for k, v in p.rates.items()},
            **({"near": {"rates": {k: round(v, RATE_DECIMALS) for k, v in p.near.rates.items()},
                         "half_life_days": p.near.half_life}} if p.near is not None else {}),
            "timeline": p.timeline(),
            "parts": p.parts,
            "prior": inputs.prior_source,
        },
        "pipeline_run_id": run_id,
    }


def build_rows(inputs: LiveInputs, morning: Morning, coeffs: Coefficients, run_id, source: str = SOURCE) -> list[dict]:
    """The morning's projection of every player as rows, read with the notes `inputs` carries."""
    projections = project(morning, coeffs, inputs.known, inputs.role_notes, inputs.statuses, inputs.words)
    for pid, note in inputs.notes.items():
        # Which note an absence was read from, for the reasons shown later
        if inputs.standings[pid].games and pid in projections:
            projections[pid].parts.setdefault("known", {})["note"] = note.id
    return [row_of(p, inputs, coeffs, run_id, source) for p in projections.values()]
