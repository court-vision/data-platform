#!/usr/bin/env bash
# Writes the types of the API the dashboard calls, src/types/generated/api.ts, from the code in this checkout
# (scripts/export_openapi.py) with typestry's generator (the devDependency). CI fails when the file is behind.
#
#   bun run generate:api
#   PYTHON=<path> when neither .venv nor python3 has requirements.txt installed
set -euo pipefail
cd "$(dirname "$0")/.."

python=${PYTHON:-../.venv/bin/python}
[ -x "$(command -v "$python")" ] || python=python3
document=$(mktemp)
trap 'rm -f "$document"' EXIT

"$python" ../scripts/export_openapi.py > "$document"
PYTHONPATH=node_modules/typestry python3 -m gen types "$document" --to src/types/generated/api.ts
