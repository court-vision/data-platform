"""
Did the player take the floor?

`minutes_to_int` (cv-core) truncates to whole minutes. That is the number the
`min` columns store, but it cannot answer whether a player played: a 40-second
appearance truncates to 0, the same as a DNP. The NBA counts that game (season
GP goes up) and whatever happened in it, so the live box-score pipeline asks
this instead and skips a player only when no time was played at all: its source
lists the whole roster. The game log lists only who played, so every one of its
rows is kept (services/facts/game_logs.py), and this only settles its `min`.

Lives beside the cv-core shim rather than in it: only the pipelines that write
box scores ask the question, and the shim (`__init__.py`) takes no code.
"""

import math
import re
from numbers import Real
from typing import Union

# "PT34M56.00S", and the whole-minute "PT34M" that `minutesCalculated` carries.
_ISO_DURATION = re.compile(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?$")


def seconds_played(raw: Union[str, int, float, None]) -> float:
    """
    Seconds on the floor, from any minutes format the NBA sends.

    Handles:
    - Float minutes 0.67 -> 40.2           (PlayerGameLogs MIN)
    - ISO 8601 duration "PT00M40.00S" -> 40.0  (live BoxScore `minutes`)
    - String "0:40" -> 40.0
    - None, NaN, "" and anything unreadable -> 0.0
    - Anything that is not a finite, positive time ("nan", "inf", "-0:30") -> 0.0

    Examples:
        >>> seconds_played("PT00M40.00S")
        40.0
        >>> seconds_played("34:56")
        2096.0
        >>> seconds_played(None)
        0.0
    """
    if raw is None or isinstance(raw, bool):
        return 0.0

    if isinstance(raw, Real):
        return _played(float(raw) * 60)

    s = str(raw).strip()
    # A minus sign is never time on the floor, and has to be read off the
    # string: int("-0") is 0, so "-0:30" would come out as thirty seconds.
    if not s or s.startswith("-"):
        return 0.0

    if s.startswith("PT"):
        match = _ISO_DURATION.match(s)
        if not match:
            return 0.0
        hours, minutes, seconds = (float(part) if part else 0.0 for part in match.groups())
        return _played(hours * 3600 + minutes * 60 + seconds)

    try:
        if ":" in s:
            minutes, seconds = s.split(":", 1)
            return _played(int(minutes) * 60 + float(seconds))
        return _played(float(s) * 60)
    except (ValueError, OverflowError):
        return 0.0


def _played(seconds: float) -> float:
    """
    Only a finite, positive number of seconds is time played.

    float() reads "nan" and "inf" as numbers, and the callers skip a row on
    `seconds_played(...) <= 0`, which NaN and infinity both fail: without this
    a non-appearance would get a row.
    """
    return seconds if math.isfinite(seconds) and seconds > 0 else 0.0
