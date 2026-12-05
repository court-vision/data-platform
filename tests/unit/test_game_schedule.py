"""When the league game log's row for a game counts as its final score.

The decisions behind tests/integration/test_game_schedule_pipeline.py, on their
own: the log's word (a winner and a loser) and the final box score's.
"""

import pytest

from pipelines.game_schedule import decided, trails


@pytest.mark.unit
@pytest.mark.parametrize(
    ("outcomes", "expected"),
    [
        ({"LAC": "L", "MIN": "W"}, True),
        ({"LAC": "l", "MIN": "w"}, True),
        # Being played: no result on either row, however the log spells that.
        ({"LAC": None, "MIN": None}, False),
        ({"LAC": "", "MIN": None}, False),
        ({"LAC": "", "MIN": ""}, False),
        # Half a result is not one.
        ({"LAC": "L", "MIN": None}, False),
        ({"LAC": "W", "MIN": "W"}, False),
        # One row of the game so far.
        ({"LAC": "L"}, False),
        # The payload has no such column: it cannot say, and is read as it always was.
        ({}, True),
    ],
)
def test_decided(outcomes, expected) -> None:
    assert decided(outcomes) is expected


FINAL = {"LAC": 122, "MIN": 124}


@pytest.mark.unit
@pytest.mark.parametrize(
    ("logged", "final", "expected"),
    [
        ({"LAC": 104, "MIN": 107}, FINAL, True),
        # One team level, the other short: still an earlier moment.
        ({"LAC": 122, "MIN": 121}, FINAL, True),
        ({"LAC": None, "MIN": 124}, FINAL, True),
        # Level, or ahead: the log is the later word.
        ({"LAC": 122, "MIN": 124}, FINAL, False),
        ({"LAC": 122, "MIN": 126}, FINAL, False),
        # One up and one down is not an earlier moment of the same game.
        ({"LAC": 123, "MIN": 120}, FINAL, False),
        # Nothing to compare with.
        ({"LAC": 104, "MIN": 107}, None, False),
        ({"LAC": 104, "MIN": 107}, {}, False),
        # A final the scoreboard gave without points, or for other teams.
        ({"LAC": 104, "MIN": 107}, {"LAC": 0, "MIN": 0}, False),
        ({"LAC": 104, "MIN": 107}, {"LAL": 122, "MIN": 124}, False),
    ],
)
def test_trails(logged, final, expected) -> None:
    assert trails(logged, final) is expected
