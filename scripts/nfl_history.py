"""
Every NFL season since a year, as files: what the football model is fitted and tested on.

    python scripts/nfl_history.py --since 2012 --out history/

Four gzipped files with a JSON object a line, each shaped like a row of the table it is named after: `players`, `games`,
`player_weeks` and `week_reports` (schema `nfl`). They are made by the code that fills the tables
(`services/nfl_facts.py`), from the public files of nflverse and from ESPN, and no database is read or written. Fifteen seasons take
about a minute.
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
# the settings ask for both as they load; nothing here opens the database or serves a route
os.environ.setdefault("DATABASE_URL", "postgresql://nobody@localhost/none")
os.environ.setdefault("PIPELINE_API_TOKEN", "none")

from pipelines.extractors.espn_nfl import EspnNflExtractor  # noqa: E402
from pipelines.extractors.nflverse import NflverseExtractor  # noqa: E402
from pipelines.transformers import nfl  # noqa: E402
from services.nfl_facts import Everybody, Season, espn_lines, merge_players, read_season  # noqa: E402

_everybody: list[Everybody] = []


def _start(everybody: Everybody) -> None:
    _everybody.append(everybody)


def _season(season: int) -> Season:
    return read_season(season, _everybody[0], NflverseExtractor(), espn_lines(season, EspnNflExtractor()))


def _write(path: Path, rows: list[dict]) -> None:
    def plain(value: Any) -> str:
        if isinstance(value, datetime):
            return value.isoformat()
        raise TypeError(type(value).__name__)

    with gzip.open(path, "wt", encoding="utf-8", compresslevel=6) as out:
        for row in rows:
            out.write(json.dumps(row, default=plain, separators=(",", ":"), ensure_ascii=False) + "\n")
    print(f"{path}: {len(rows)} rows, {path.stat().st_size // 1024} KB")


def main() -> None:
    asked = argparse.ArgumentParser(description=(__doc__ or "").strip().splitlines()[0])
    asked.add_argument("--since", type=int, default=2012)
    asked.add_argument("--out", type=Path, required=True)
    args = asked.parse_args()
    espn = EspnNflExtractor()
    newest, _ = espn.current_week()
    everybody = Everybody.read(NflverseExtractor(), args.since)
    seasons = range(args.since, newest + 1)
    with ProcessPoolExecutor(4, initializer=_start, initargs=(everybody,)) as pool:
        read = list(pool.map(_season, seasons))
    args.out.mkdir(parents=True, exist_ok=True)
    defenses = nfl.defenses(espn.pro_teams(newest))
    _write(args.out / "players.jsonl.gz", merge_players([*(s.players for s in read), defenses]))
    _write(args.out / "games.jsonl.gz", [row for s in read for row in s.games])
    _write(args.out / "player_weeks.jsonl.gz", [row for s in read for row in s.player_weeks])
    _write(args.out / "week_reports.jsonl.gz", [row for s in read for row in s.week_reports])


if __name__ == "__main__":
    main()
