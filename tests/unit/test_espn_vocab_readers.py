"""
The ESPN maps here are read from cv-core (`cv_core.espn_vocab`) since v0.3.0.

They feed stored words, so these tests pin what lands in the tables against
the literal values the hand copies held: a rename in cv-core should fail here
instead of changing a column's vocabulary.
"""

import pytest

from pipelines.extractors.espn_injuries import ESPN_TO_NBA_TRICODE
from pipelines.transformers.availability import FANTASY_STATUSES, INJURY_LABELS, VERDICTS
from pipelines.transformers.category_scores import espn_scoring_format

pytestmark = pytest.mark.unit


def test_player_injuries_keeps_its_words():
    # What ESPN fantasy's word ends as in nba.player_injuries: its report status
    # (cv-core's map), then the verdict's label (the availability pipeline's copy,
    # the table's only writer since espn_injury_status was retired).
    assert {raw: INJURY_LABELS[status] for raw, status in FANTASY_STATUSES.items()} == {
        "OUT": "Out",
        "SUSPENSION": "Out",
        "INJURY_RESERVE": "Out",
        "DOUBTFUL": "Doubtful",
        "QUESTIONABLE": "Questionable",
        "DAY_TO_DAY": "Questionable",                 # the table has no day-to-day
        "PROBABLE": "Probable",
        "ACTIVE": "Available",
    }
    # Every verdict a player can be given has a word there; "unknown" says nothing.
    assert set(INJURY_LABELS) == VERDICTS - {"unknown"}


def test_the_availability_report_keeps_its_statuses():
    assert dict(FANTASY_STATUSES) == {
        "OUT": "out",
        "SUSPENSION": "out",
        "INJURY_RESERVE": "out",
        "DOUBTFUL": "doubtful",
        "QUESTIONABLE": "questionable",
        "DAY_TO_DAY": "day_to_day",
        "PROBABLE": "probable",
        "ACTIVE": "available",
    }
    assert set(FANTASY_STATUSES.values()) <= VERDICTS


def test_the_site_api_short_forms_become_tricodes():
    assert ESPN_TO_NBA_TRICODE == {
        "GS": "GSW", "NO": "NOP", "NY": "NYK", "SA": "SAS", "UTAH": "UTA", "WSH": "WAS",
    }


@pytest.mark.parametrize("settings, expected", [
    ({"scoringSettings": {"scoringType": "H2H_POINTS"}}, "points"),
    ({"scoringSettings": {"scoringType": "TOTAL_SEASON_POINTS"}}, "points"),
    ({"scoringSettings": {"scoringType": "H2H_CATEGORY"}}, "categories"),
    ({"scoringSettings": {"scoringType": "H2H_MOST_CATEGORIES"}}, "categories"),
    ({"scoringSettings": {"scoringType": "ROTO"}}, "roto"),
    ({"scoringSettings": {"scoringType": "SOMETHING_NEW"}}, "points"),
    ({"scoringSettings": {}}, "points"),
    ({}, "points"),
    (None, "points"),
])
def test_scoring_format(settings, expected):
    assert espn_scoring_format(settings) == expected
