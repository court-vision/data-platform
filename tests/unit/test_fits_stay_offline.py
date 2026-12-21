"""
The Python copy of the projection models is not part of the service (step 6c of "Facts in
Python, processing in Rust").

Every number Court Vision publishes is the pricing engine's. The Python models are kept in
`fits/` for the offline coefficient fits, which measure a model by running it, and for the
tools and tests that hold the copy to the engine. Nothing the service runs may import that
package: the Docker image does not carry it, so an import would stop the service at start, and
a model that runs in the service is a second answer to a question the engine owns.

Read off the source, so an import inside a function counts too.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
# What the service is made of: every package the image copies, and its two entry points
SERVICE = ("api", "core", "db", "pipelines", "schemas", "services", "utils", "main.py", "main_public.py")
OFFLINE = "fits"


def _sources() -> list[Path]:
    found: list[Path] = []
    for name in SERVICE:
        path = ROOT / name
        found.extend(sorted(path.rglob("*.py")) if path.is_dir() else [path])
    return found


def _imports(source: str) -> set[str]:
    """Every module a source file names in an import, wherever in the file it stands."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names.add(node.module)
            # `from fits import live_projection_model` names the package on its other side
            names.update(f"{node.module}.{alias.name}" for alias in node.names)
    return names


def _offline(names: set[str]) -> set[str]:
    return {name for name in names if name == OFFLINE or name.startswith(OFFLINE + ".")}


def test_the_service_is_what_the_image_carries():
    """The folders this test reads are the ones the Dockerfile copies, and `fits` is not one:
    the build is told to leave it out whatever a later COPY names."""
    copied = {
        line.split()[1].strip("./")
        for line in (ROOT / "Dockerfile").read_text().splitlines()
        if line.startswith("COPY ") and "--from" not in line
    }
    assert OFFLINE not in copied
    assert set(SERVICE) <= copied, sorted(set(SERVICE) - copied)
    assert f"{OFFLINE}/" in (ROOT / ".dockerignore").read_text().splitlines()
    assert (ROOT / OFFLINE / "__init__.py").exists()


def test_nothing_the_service_runs_imports_the_python_models():
    sources = _sources()
    assert len(sources) > 100                       # the walk found the service
    reaching = {
        str(path.relative_to(ROOT)): sorted(found)
        for path in sources
        if (found := _offline(_imports(path.read_text())))
    }
    assert reaching == {}, f"the service imports the offline models: {reaching}"


def test_the_check_sees_an_import_wherever_it_stands():
    source = (
        "import os\n"
        "from fits import live_projection_model\n"
        "def later():\n"
        "    from fits.projection_model import project\n"
        "    import fits.live_projection_fit as fitting\n"
    )
    assert _offline(_imports(source)) == {
        "fits", "fits.live_projection_model", "fits.projection_model", "fits.projection_model.project",
        "fits.live_projection_fit"}
    # a name that only starts the same way is not the package, nor is a sibling module called so
    assert _offline(_imports("from services.profits import margin\nimport fitsio\nfrom . import fits\n")) == set()


def test_the_models_shapes_are_the_services_own():
    """The copy reads the facts in the shapes the service carries them in, so there is one
    definition of a box-score line, a prior, a history row: the service's."""
    from fits import live_projection_model, projection_model
    from services import live_projection_shapes, projection_shapes

    for name in ("LINE_KEYS", "BoxLine", "Prior", "Availability"):
        assert getattr(live_projection_model, name) is getattr(live_projection_shapes, name)
    for name in ("RATE_KEYS", "HistoryRow", "Coefficients", "EspnLine", "Adjustment", "Projection", "Breakdown"):
        assert getattr(projection_model, name) is getattr(projection_shapes, name)
