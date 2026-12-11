"""The mirror check's shape entries: a backend class and a data-platform tuple
of field names that must name the same fields (scripts/check_backend_mirror.py)."""

from pathlib import Path

import pytest

from scripts import check_backend_mirror as mirror

pytestmark = pytest.mark.unit

ITEM = '''
class LivePlayerItem(ApiModel):
    """One player's line."""

    espn_id: Optional[int] = None
    player_id: int
    game_date: str
    fpts: int
'''

SHAPES = [("schemas/live.py", "LivePlayerItem", "services/live_sheet.py", "LINE_FIELDS", ("game_date",))]


def _sides(tmp_path: Path, fields: str) -> tuple[Path, Path]:
    backend, dp = tmp_path / "backend", tmp_path / "dp"
    (backend / "schemas").mkdir(parents=True)
    (dp / "services").mkdir(parents=True)
    (backend / "schemas" / "live.py").write_text(ITEM)
    (dp / "services" / "live_sheet.py").write_text(f"LINE_FIELDS = (\n    {fields}\n)\n")
    return backend, dp


def test_the_same_fields_are_clean(tmp_path):
    backend, dp = _sides(tmp_path, '"player_id", "espn_id", "fpts",')
    assert mirror.shape_drift(backend, dp, SHAPES) == []


def test_a_field_the_backend_added_is_named(tmp_path):
    backend, dp = _sides(tmp_path, '"player_id", "fpts",')
    (line,) = mirror.shape_drift(backend, dp, SHAPES)
    assert line.startswith("SHAPE") and "only in LivePlayerItem: ['espn_id']" in line


def test_a_field_only_the_sheet_has_is_named(tmp_path):
    backend, dp = _sides(tmp_path, '"player_id", "espn_id", "fpts", "plus_minus",')
    (line,) = mirror.shape_drift(backend, dp, SHAPES)
    assert "only in LINE_FIELDS: ['plus_minus']" in line


def test_a_side_gone_is_missing(tmp_path):
    backend, dp = _sides(tmp_path, '"player_id",')
    (dp / "services" / "live_sheet.py").write_text("OTHER = ()\n")
    (line,) = mirror.shape_drift(backend, dp, SHAPES)
    assert line.startswith("MISSING")


def test_the_real_entry_points_at_the_sheet_s_tuple():
    # This repo's side of every entry is there (the backend side is CI's mirror job).
    for _, _, drel, tup, _ in mirror.SHAPE_MIRRORS:
        assert mirror._tuple_names(mirror.DP_ROOT / drel, tup)
