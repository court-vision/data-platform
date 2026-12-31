"""
A player's games ahead in the few stretches a reader takes in.

The engine stores them as runs of alike games (`raw.timeline`: first day, last day, games, chance,
minutes, usage), and a price reads the run its day falls in. The second night of a back-to-back has
a chance of its own, so each one is a run of one game: a regular's season is some twenty runs. That
is right for a price and too much to read. Here a second night counts in the stretch it falls in, at
that stretch's average, and the runs it kept apart are one stretch again. One the day after the
first game ahead stays its own: a report may have spoken for it already, and it is the one a reader
has to know of.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Iterable, Sequence

# How near a run is to the start of a stretch to be part of it: chance, minutes, usage. The steps the
# engine makes its runs with.
ALIKE = (0.04, 0.6, 0.01)
# A second night's chance over the stretch's own, and how far its minutes and usage are from it (his
# teammates sit too): anything else that day is news (ruled out, back, or another role)
SECOND_NIGHT = (0.4, 1.2)
SECOND_NIGHT_ROLE = (3.0, 0.05)


def _alike(run: Sequence, head: Sequence) -> bool:
    return all(abs(a - b) <= step + 1e-9 for a, b, step in zip(run[3:6], head[3:6], ALIKE))


def _second_night(run: Sequence, before: Sequence, head: Sequence) -> bool:
    low, high = SECOND_NIGHT
    return (
        run[2] == 1 and date.fromisoformat(run[0]) - date.fromisoformat(before[1]) == timedelta(days=1)
        and head[3] > 0 and low * head[3] <= run[3] <= high * head[3]
        and all(abs(a - b) <= step + 1e-9 for a, b, step in zip(run[4:6], head[4:6], SECOND_NIGHT_ROLE))
    )


def stretches(runs: Iterable[Sequence]) -> list[list]:
    """A stored timeline with its second nights counted in the runs around them, in the same six fields."""
    # each stretch's runs: the ones after the first are held to it
    parts: list[list[Sequence]] = []
    for run in runs:
        near = bool(parts) and date.fromisoformat(run[0]) - date.fromisoformat(parts[0][0][0]) == timedelta(days=1)
        if parts and (_alike(run, parts[-1][0]) or (not near and _second_night(run, parts[-1][-1], parts[-1][0]))):
            parts[-1].append(run)
        else:
            parts.append([run])
    out: list[list] = []
    for part in parts:
        games = sum(run[2] for run in part)
        means = (round(sum(run[i] * run[2] for run in part) / games, places) for i, places in ((3, 3), (4, 1), (5, 3)))
        out.append([part[0][0], part[-1][1], games, *means] if len(part) > 1 else list(part[0]))
    return out
