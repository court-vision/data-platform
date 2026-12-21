"""
The Python copy of the two projection models, and the fits that measure it.

Not part of the service. The numbers Court Vision publishes are the pricing
engine's (the features service, Rust; "Facts in Python, processing in Rust"):
since the plan's step 6c nothing under `api/`, `pipelines/`, `services/`,
`core/` or `db/` may import this package (tests/unit/test_fits_stay_offline.py),
and the Docker image does not carry it.

What is here, and why it is kept:

- `live_projection_model.py`, `projection_model.py`: the live and the preseason
  projection as Python, rule for rule what the engine holds
  (`engine/src/model.rs`, `engine/src/preseason.rs` there).
- `live_projection_fit.py`, `projection_fit.py`: the coefficient fits and their
  backtests, run by hand (`scripts/fit_live_projection.py`,
  `scripts/fit_cv_projection.py`). Fitting stays offline in Python, and a fit
  measures a model by running it, which is why the copy is kept.
- `live_projection_rows.py`: the copy on a morning's stored facts (the
  coefficients, the season as it reads it, the rows it would store). What keeps
  the copy equal to the engine reads it: the corpus the engine's parity test
  replays (`scripts/dump_engine_corpus.py`), the seeded database its Postgres
  tests read (`scripts/engine_db_check.py`), and the stand-in that answers for
  the engine in this repository's tests (`tests/engine_standin.py`).

The rule that follows: a change to a model is made in the engine and here
together, and the engine's recorded mornings and leagues are remade from here,
so the fits keep measuring the model that is in use.
"""
