"""What the stat lines of every sport have in common on their way into a table."""

from __future__ import annotations

from collections.abc import Mapping
from zoneinfo import ZoneInfo

EASTERN = ZoneInfo("America/New_York")


def trim(value: float) -> float | int:
    """A count as it is stored: whole where it is whole, else to three places."""
    rounded = round(value, 3)
    return int(rounded) if rounded == int(rounded) else rounded


def trimmed(line: Mapping[str, float]) -> dict[str, float | int]:
    """A line without what rounds to nothing."""
    return {key: count for key, value in line.items() if (count := trim(value))}
