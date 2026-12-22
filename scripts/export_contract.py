"""
Print this service's contract (api/contract.py): the calls whose answers others read by type, as
OpenAPI. No server and no database.

    python scripts/export_contract.py > data-platform.json

CI publishes the output to the type registry (.github/workflows/contract.yml). It keeps the order the
models are written in, so the types generated from it read the same way.
"""

import contextlib
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

# Settings only need these to exist; their values are never used.
os.environ.setdefault("DATABASE_URL", "postgresql://x:x@localhost:5432/x")
os.environ.setdefault("PIPELINE_API_TOKEN", "export-only")

# stdout is the JSON and nothing else: anything an import prints goes to stderr.
with contextlib.redirect_stdout(sys.stderr):
    from api.contract import contract  # noqa: E402

json.dump(contract(), sys.stdout, indent=2, ensure_ascii=False)
sys.stdout.write("\n")
