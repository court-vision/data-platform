"""
Model versions: the refits of the pricing model that are stored
(nba.model_versions, written by pipelines/model_refit.py), and which one the
engine prices from. For the dashboard's /model/versions page.

A version is a refit of one file, the coefficients a build of the engine
carries. When a build comes with a new file (the model gained a part), the
versions of the old one stop counting, here as in the engine. Which file it
carries now is the engine's to say, so without the engine this page has no
answer, and nothing can be adopted.

Adopting, dropping and its trial (pipelines/model_trial.py) are the only
changes ever made to a stored version. Who adopts or drops one pokes the engine
afterwards (`services.clients.flows_client.poke_engine`): it reads the table again at
its next build, and that asks it for one.
"""

from __future__ import annotations

import re
from contextlib import contextmanager
from datetime import date, datetime, timezone
from typing import Iterator, Optional

from typestry import features

from core.locks import NAMESPACE, lock_key
from db.base import db
from db.models.nba import ModelVersion
from schemas.model_versions import ModelVersionEntry, ModelVersionMoved, ModelVersions, ModelVersionTrial
from services.facts import model_ideas
from services.clients.engine_client import EngineClient, engine_client_from_settings

# How the engine names version 3 of its file: `<the file's version>+fit-3`
_REFIT = re.compile(r"\+fit-(\d+)$")
DASHBOARD = "dashboard"
TRIAL = "trial"
WRITE_LOCK = "model_versions_write"


class EngineSilent(RuntimeError):
    """The engine did not say which file it carries."""


class NoSuchVersion(LookupError):
    """There is no version by that number."""


class NotNow(RuntimeError):
    """The version can't be adopted, or dropped, as things stand. The message says why."""


def engine_file(client: Optional[EngineClient] = None) -> str:
    """The version of the file the engine carries."""
    found = (client or engine_client_from_settings()).experiments()
    if not found.available:
        raise EngineSilent(found.reason or "no answer")
    return found.model


def _entry(row: ModelVersion, file: str, in_force: Optional[int], trying: Optional[int]) -> ModelVersionEntry:
    held_to = _REFIT.search(row.held_to)
    return ModelVersionEntry(
        id=row.id, created_at=row.created_at, held_to=int(held_to[1]) if held_to else None,
        of_this_file=row.base == file, in_force=row.id == in_force, adopted_at=row.adopted_at,
        adopted_by=row.adopted_by, dropped_at=row.dropped_at, on_trial=row.id == trying, trial=_trial(row.trial),
        seasons=row.seasons, nights=row.nights, lines=row.lines, verdict=row.verdict,
        passes=row.passes, board=[model_ideas.mark(m) for m in row.board],
        groups=[model_ideas.group(g) for g in row.groups], moved=[ModelVersionMoved(**m) for m in row.moved],
    )


def _trial(stored: Optional[features.Trial]) -> Optional[ModelVersionTrial]:
    if stored is None:
        return None
    return ModelVersionTrial(
        nights=[date.fromisoformat(night) for night in stored["nights"]], takes=stored["takes"], lines=stored["lines"],
        board=[model_ideas.mark(m) for m in stored["board"]], outcome=stored["outcome"],
    )


def listing(file: str) -> ModelVersions:
    """Every version stored, the newest first, for an engine that carries `file`."""
    V = ModelVersion
    if not V.table_exists():
        # the backend's migration 0086 has not been applied yet
        return ModelVersions(file=file, in_force=None, before=None, versions=[])
    now, before = (_standing(file) + [None, None])[:2]
    trying = on_trial(file)
    rows = V.select(*(field for name, field in V._meta.fields.items() if name != "weights")).order_by(V.id.desc())
    return ModelVersions(file=file, in_force=now, before=before, versions=[
        _entry(row, file, now, trying.id if trying else None) for row in rows])


def _standing(file: str) -> list[int]:
    """The versions of `file` that are adopted and not dropped, the one in force first."""
    return [row.id for row in ModelVersion.standing(file)]


def on_trial(file: str) -> Optional[ModelVersion]:
    """The refit of `file` that is to be tried on new games: the newest one, when it passed on past
    seasons, was never in force and has not been tried to the end, and the numbers it was held to are
    still the ones in force."""
    V = ModelVersion
    newest = V.select().where(V.base == file).order_by(V.id.desc()).first()
    if newest is None or not newest.passes or newest.adopted_at or newest.trial_ended_at:
        return None
    now = _standing(file)[:1]
    return newest if newest.held_to == (f"{file}+fit-{now[0]}" if now else file) else None


@contextmanager
def _alone() -> Iterator[None]:
    """A transaction in which nobody else changes what is in force. A press on the page and the end of
    a trial can come together, and each first reads what the other is about to change."""
    with db.atomic():
        db.execute_sql("SELECT pg_advisory_xact_lock(%s, %s)", (NAMESPACE, lock_key(WRITE_LOCK)))
        yield


def tried(version_id: int, file: str, trial: features.Trial) -> bool:
    """Store how a refit's trial stands, and put it in force when it held. False, and nothing stored,
    when it is not the one on trial any more."""
    with _alone():
        version = on_trial(file)
        if version is None or version.id != version_id:
            return False
        ended = trial["outcome"] != "running"
        _write(version_id, trial=dict(trial), trial_ended_at=datetime.now(timezone.utc) if ended else None)
        if trial["outcome"] == "held":
            adopt(version_id, file, by=TRIAL)
    return True


def adopt(version_id: int, file: str, by: str = DASHBOARD) -> None:
    """Have the engine price from a version from its next build on."""
    with _alone():
        row = _version(version_id)
        if not row.passes:
            raise NotNow(f"Version {version_id} did no better on past seasons, or worse at something")
        if row.base != file:
            raise NotNow(f"Version {version_id} is a refit of an older file than the one the engine carries now")
        if (row.trial or {}).get("outcome") == "harmed":
            raise NotNow(f"Version {version_id} did worse than the live numbers on new games")
        if _standing(file)[:1] == [version_id]:
            raise NotNow(f"Version {version_id} is in force already")
        _end_trial(file, but=version_id)
        _write(version_id, adopted_at=datetime.now(timezone.utc), adopted_by=by, dropped_at=None)


def drop(version_id: int, file: str) -> Optional[int]:
    """Go back from the version in force to the one adopted before it, which is returned; None: the
    engine's own file."""
    with _alone():
        _version(version_id)
        standing = _standing(file)
        if standing[:1] != [version_id]:
            raise NotNow(f"Version {version_id} is not the one in force")
        _end_trial(file)
        _write(version_id, dropped_at=datetime.now(timezone.utc))
        return standing[1] if len(standing) > 1 else None


def _end_trial(file: str, but: Optional[int] = None) -> None:
    """Other numbers are about to come in force, which the refit on trial was not held to. Its trial ends
    for good: it does not take up again when the numbers it was held to come back."""
    trying = on_trial(file)
    if trying is not None and trying.id != but:
        _write(trying.id, trial_ended_at=datetime.now(timezone.utc))


def _version(version_id: int) -> ModelVersion:
    row = ModelVersion.get_or_none(ModelVersion.id == version_id) if ModelVersion.table_exists() else None
    if row is None:
        raise NoSuchVersion(f"There is no version {version_id}")
    return row


def _write(version_id: int, **values) -> None:
    ModelVersion.update(values).where(ModelVersion.id == version_id).execute()
