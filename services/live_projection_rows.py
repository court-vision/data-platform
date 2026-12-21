"""
The Python live model's rows: every player's projection as nba.player_projections
stored it until step 6a of "Facts in Python, processing in Rust".

Since then the stored rows are the pricing engine's (pipelines/live_projection.py
asks it through services.engine_client), and nothing that serves a request or
runs a pipeline builds these. They are kept, with the model they are made from
(services.live_projection_model), for what checks the engine against the Python
until the plan's step 6c deletes the model: the corpus the engine's parity test
replays (scripts/dump_engine_corpus.py), the seeded database its Postgres tests
read (scripts/engine_db_check.py), and the stand-in engine this repository's
tests run its pipelines on (tests/engine_standin.py).
"""

from __future__ import annotations

from services.live_projection_inputs import LiveInputs, projection_version
from services.live_projection_model import Coefficients, LiveProjection, Morning, project

SOURCE = "cv_live"
RATE_DECIMALS = 5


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
            "timeline": p.timeline(),
            "parts": p.parts,
            "prior": inputs.prior_source,
        },
        "pipeline_run_id": run_id,
    }


def build_rows(inputs: LiveInputs, morning: Morning, coeffs: Coefficients, run_id, source: str = SOURCE) -> list[dict]:
    """The morning's projection of every player as rows, read with the notes `inputs` carries."""
    projections = project(morning, coeffs, inputs.known, inputs.role_notes, inputs.statuses)
    for pid, note in inputs.notes.items():
        # Which note an absence was read from, for the reasons shown later
        if inputs.standings[pid].games and pid in projections:
            projections[pid].parts.setdefault("known", {})["note"] = note.id
    return [row_of(p, inputs, coeffs, run_id, source) for p in projections.values()]
