"""
Mirror-drift guard: the files still hand-duplicated with the backend.

cv-core (PRODUCTION_READINESS item 5) extracted the shareable modules, but
Peewee models, extractor bases and a handful of glue files remain duplicated —
each repo's copy must stay byte-identical to the other's, and until this
script existed the only thing enforcing that was memory. ~1,000 lines drifted
that way, including a Philadelphia/Phoenix disagreement in the Yahoo team map
and a rolling-stats freshness gate only one repo had.

    python scripts/check_backend_mirror.py [--backend ../backend]

Exit codes: 0 clean, 1 drift found, 2 backend checkout not found (skip, not
fail — CI without a sibling checkout should treat 2 as "not applicable").

Three lists, maintained here:
- MIRRORED: same path in both repos, must be byte-identical. Includes the
  cv-core shims — they are identical one-liners in both repos, so the guard
  watches them too.
- SHAPE_MIRRORS: a backend Pydantic class and a data-platform tuple of field
  names that must name the same fields (a shape one repo builds and the other
  serves, not a shared file).
- KNOWN_DIVERGED: same path, deliberately different (two DB runtimes, forked
  settings, role-specific model helpers). Documented so the WARN list below
  only ever names *new* convergence candidates.

Run this before touching any mirrored file; when a mirrored file must change,
change it in both repos in the same sitting and run this again. CI runs it too:
the `mirror` job in .github/workflows/data-platform-tests.yml, against
backend's branch of the same name (or main) on a pull request, and against
backend's main on main and nightly.
"""

from __future__ import annotations

import argparse
import ast
import filecmp
import os
import sys
from pathlib import Path

DP_ROOT = Path(__file__).resolve().parent.parent

# Same path both sides, byte-identical required.
MIRRORED = [
    "api/__init__.py",
    "api/v1/__init__.py",
    "cv_core/crypto.py",                  # shim over cv_core
    "cv_core/logging.py",                 # shim over cv_core
    "cv_core/nba_calendar.py",            # shim over cv_core
    "cv_core/pipeline_auth.py",           # bearer guard for the pipeline-token routes on both sides
    "cv_core/season.py",                  # shim over cv_core
    "cv_core/db/models/lineup_snapshots.py",  # dp writes, backend reads (matchup past days)
    "cv_core/db/models/move_outcomes.py",       # dp writes (move_ledger's rebuild), backend reads
    "cv_core/db/models/nba/analyst_reads.py",  # dp writes (analyst pipeline) and reads (the morning digest)
    "cv_core/db/models/nba/availability.py",   # dp writes (availability pipeline), backend reads
    "cv_core/db/models/nba/daily_rankings.py",  # dp writes (daily_rankings pipeline), backend reads
    "cv_core/db/models/nba/draft_market.py",
    "cv_core/db/models/nba/game_plays.py",     # dp writes (services/game_plays.py), backend reads
    "cv_core/db/models/nba/news.py",           # dp writes (news pipeline), backend reads
    "cv_core/db/models/nba/news_claims.py",    # dp writes (news-claims pipeline)
    "cv_core/db/models/nba/player_advanced_stats.py",
    "cv_core/db/models/nba/player_game_stats.py",
    "cv_core/db/models/nba/player_ownership.py",
    "cv_core/db/models/nba/player_profiles.py",
    "cv_core/db/models/nba/player_projections.py",
    "cv_core/db/models/nba/player_history.py",
    "cv_core/db/models/nba/projection_adjustments.py",
    "cv_core/db/models/nba/player_season_stats.py",
    "cv_core/db/models/nba/players.py",
    "cv_core/db/models/nba/team_stats.py",
    "cv_core/db/models/nba/teams.py",
    "cv_core/db/models/notifications.py",
    "cv_core/db/models/provider_connections.py",
    "db/models/scheduled_pickups.py",     # backend writes, dp reads (the move ledger's own-write rows)
    "cv_core/db/models/stats/daily_matchup_score.py",
    "cv_core/db/models/users.py",
    "pipelines/extractors/base.py",
    "schemas/__init__.py",
    "services/__init__.py",
    "services/notification_service.py",  # the alert sender's shim: settings + tables (the sender is cv_core.notifications)
    "cv_core/schedule_service.py",      # over cv_core.season_calendar
    "utils/__init__.py",
    "cv_core/espn_vocab.py",           # shim over cv_core
    # utils/constants.py: backend-only since 2026-09-11 — nothing here imported it.
]

# Shapes one repo builds and the other serves, kept by name rather than byte:
# (backend file, Pydantic class, data-platform file, tuple of field names,
# fields the data-platform adds outside the tuple). The class's fields must be
# the tuple's names plus those extras.
SHAPE_MIRRORS = [
    # A pushed live line (services/live_sheet.py) is laid over the backend's
    # GET /v1/live/players/today line by the frontend, so it needs every field.
    ("schemas/live.py", "LivePlayerItem", "services/live_sheet.py", "LINE_FIELDS", ("game_date",)),
    # A pushed play is laid over the plays of the backend's GET /v1/games/{date}/{game_id}/plays.
    ("schemas/games.py", "GamePlay", "pipelines/transformers/plays.py", "PLAY_FIELDS", ()),
]

# Same path, deliberately different. Each entry is a decision, not an accident.
KNOWN_DIVERGED = {
    "core/health.py": "reports each service's own dependencies",
    "core/middleware.py": "dp adds dead-connection eviction, backend the CORS origins",
    "core/settings.py": "deliberately forked per service",
    "core/telemetry.py": "backend also scrubs cv's tokens and a SWID in a URL path",
    "db/base.py": "two DB runtimes (run_db executor vs run_in_db_thread)",
    "db/models/__init__.py": "different export sets",
    "db/models/nba/__init__.py": "dp adds pipeline/cron audit models",
    "cv_core/db/models/nba/games.py": "writer vs reader helpers",
    "cv_core/db/models/nba/live_game_score_snapshots.py": "dp adds the writer helpers",
    "cv_core/db/models/nba/live_player_stats.py": "dp adds finalize_* writer helpers",
    "cv_core/db/models/nba/player_injuries.py": "writer vs reader helpers",
    "cv_core/db/models/nba/player_rolling_stats.py": "backend adds the freshness gate",
    "cv_core/db/models/pipeline_run.py": "dp adds run-tracking used by gates",
    "cv_core/db/models/teams.py": "backend adds the League FK",
    "main.py": "different applications",
    "pipelines/__init__.py": "dp has the registry; backend a stub package",
    "pipelines/extractors/__init__.py": "backend exports only base and nba_api",
    "pipelines/extractors/nba_api.py": "dp is ahead (playoff bracket, abbrevs)",
    # pipelines/extractors/espn.py, yahoo.py: data-platform only since 2026-12-02
    # (backend's copies were imported by nothing and were deleted).
    "schemas/common.py": "each repo keeps its own envelope extras",
    "services/credential_service.py": "backend owns the writes; dp only hydrates and saves a renewed Yahoo token",
    "utils/patches.py": "dp adds proxy support",
}

SKIP_DIRS = {".git", "__pycache__", ".venv", "node_modules", ".pytest_cache", "temp"}


def _pyfiles(root: Path) -> dict[str, Path]:
    out: dict[str, Path] = {}
    for p in root.rglob("*.py"):
        if any(part in SKIP_DIRS or part.endswith(".egg-info") for part in p.parts):
            continue
        rel = str(p.relative_to(root))
        if rel.startswith(("tests/", "scripts/")):
            continue
        out[rel] = p
    return out


def _class_fields(path: Path, name: str) -> set[str] | None:
    """The annotated fields of class `name` in `path` (None when it isn't there)."""
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.ClassDef) and node.name == name:
            return {
                stmt.target.id
                for stmt in node.body
                if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name)
            }
    return None


def _tuple_names(path: Path, name: str) -> set[str] | None:
    """The strings of the module-level tuple `name` in `path` (None when it isn't there)."""
    for node in ast.parse(path.read_text()).body:
        if (
            isinstance(node, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == name for t in node.targets)
            and isinstance(node.value, (ast.Tuple, ast.List))
        ):
            return {e.value for e in node.value.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)}
    return None


def shape_drift(backend: Path, dp_root: Path = DP_ROOT, shapes=SHAPE_MIRRORS) -> list[str]:
    """One line per SHAPE_MIRRORS entry whose two sides name different fields."""
    out: list[str] = []
    for brel, cls, drel, tup, extra in shapes:
        b, d = backend / brel, dp_root / drel
        fields = _class_fields(b, cls) if b.exists() else None
        names = _tuple_names(d, tup) if d.exists() else None
        if fields is None or names is None:
            out.append(f"MISSING  {brel}:{cls} <-> {drel}:{tup}")
            continue
        ours = names | set(extra)
        if fields != ours:
            gaps = [f"only in {cls}: {sorted(fields - ours)}"] if fields - ours else []
            gaps += [f"only in {tup}: {sorted(ours - fields)}"] if ours - fields else []
            out.append(f"SHAPE    {brel}:{cls} <-> {drel}:{tup} ({'; '.join(gaps)})")
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument(
        "--backend",
        default=os.environ.get("CV_BACKEND_PATH", str(DP_ROOT.parent / "backend")),
        help="Path to a backend checkout (default: ../backend, or $CV_BACKEND_PATH)",
    )
    args = parser.parse_args()

    backend = Path(args.backend).resolve()
    if not (backend / "main.py").exists():
        print(f"backend checkout not found at {backend} — skipping mirror check")
        return 2

    failures: list[str] = []

    for rel in MIRRORED:
        b, d = backend / rel, DP_ROOT / rel
        if not b.exists() or not d.exists():
            failures.append(f"MISSING  {rel} ({'backend' if not b.exists() else 'data-platform'} side)")
        elif not filecmp.cmp(b, d, shallow=False):
            failures.append(f"DIVERGED {rel}")

    failures += shape_drift(backend)

    # New convergence candidates: identical same-path files in neither list.
    known = set(MIRRORED) | set(KNOWN_DIVERGED)
    bfiles, dfiles = _pyfiles(backend), _pyfiles(DP_ROOT)
    candidates = sorted(
        rel for rel in set(bfiles) & set(dfiles)
        if rel not in known and filecmp.cmp(bfiles[rel], dfiles[rel], shallow=False)
    )

    if failures:
        print("Mirror drift between backend and data-platform:")
        for f in failures:
            print("  ", f)
        print(
            "\nMirrored files must change in both repos in the same sitting"
            " (or move to cv-core). See scripts/check_backend_mirror.py."
        )
        return 1

    print(
        f"mirror check clean: {len(MIRRORED)} mirrored files identical, {len(SHAPE_MIRRORS)} shapes matched"
    )
    if candidates:
        print("note — identical files not yet tracked (add to MIRRORED or KNOWN_DIVERGED):")
        for rel in candidates:
            print("  ", rel)
    return 0


if __name__ == "__main__":
    sys.exit(main())
