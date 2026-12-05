"""Which stored box-score lines the NBA's game log has since changed.

The comparison behind tests/integration/test_game_log_corrections_pipeline.py,
on its own (pipelines/game_log_corrections.py).
"""

from datetime import date

import pandas as pd
import pytest

from pipelines.game_log_corrections import LOG_COLUMNS, changes, corrections, first_night, log_rows
from pipelines.game_logs import box_score_stats

NOV_20 = date(2026, 11, 20)
THROUGH = date(2026, 12, 3)
PHX_UTA = "0022600229"
BOOKER = 1626164


def _row(player_id=BOOKER, game_id=PHX_UTA, day="2026-11-20T00:00:00", team="PHX", minutes=36.4, **stats) -> dict:
    """One PlayerGameLogs row. Booker against Utah, as the log has it now."""
    line = {
        "PTS": 31, "REB": 4, "AST": 7, "STL": 1, "BLK": 0, "TOV": 4,
        "FGM": 11, "FGA": 21, "FG3M": 3, "FG3A": 8, "FTM": 6, "FTA": 6,
        "OREB": 1, "DREB": 3, "PF": 2, "PLUS_MINUS": 9,
    }
    line.update(stats)
    return {
        "GAME_ID": game_id, "GAME_DATE": day, "PLAYER_ID": player_id, "PLAYER_NAME": f"Player {player_id}",
        "TEAM_ABBREVIATION": team, "MIN": minutes, **line,
    }


def _stored(row: dict, id: int = 1, game: bool = True, game_date: date = NOV_20, **was) -> dict:
    """The line the table holds for a log row, with what was different about it."""
    line = box_score_stats(row)
    line.pop("fpts")
    return {
        "id": id, "player": row["PLAYER_ID"], "game": row["GAME_ID"] if game else None,
        "game_date": game_date, "team": row["TEAM_ABBREVIATION"], **line, **was,
    }


@pytest.mark.unit
class TestChanges:
    def test_a_line_the_log_agrees_with_has_none(self):
        row = _row()
        assert changes(box_score_stats(row), "PHX", _stored(row)) == {}

    def test_a_turnover_added_and_a_shot_taken_off(self):
        """Devin Booker, 2026-11-20: stored on the night with 3 turnovers and 22 shots."""
        row = _row()
        assert changes(box_score_stats(row), "PHX", _stored(row, tov=3, fga=22)) == {
            "tov": (3, 4), "fga": (22, 21),
        }

    def test_minutes_and_the_later_columns_are_compared_too(self):
        row = _row()
        assert changes(box_score_stats(row), "PHX", _stored(row, min=35, plus_minus=7)) == {
            "min": (35, 36), "plus_minus": (7, 9),
        }

    def test_a_column_one_side_does_not_have_is_not_a_change(self):
        """A row from before migration 0031, or a payload without the column."""
        row = _row()
        assert changes(box_score_stats(row), "PHX", _stored(row, oreb=None, pf=None)) == {}
        bare = {k: v for k, v in row.items() if k not in ("OREB", "DREB", "PF", "PLUS_MINUS")}
        assert changes(box_score_stats(bare), "PHX", _stored(row)) == {}

    def test_fantasy_points_are_ours_and_are_not_compared(self):
        row = _row()
        assert changes(box_score_stats(row), "PHX", {**_stored(row), "fpts": -99}) == {}

    def test_the_team_a_line_is_under(self):
        row = _row()
        assert changes(box_score_stats(row), "PHX", _stored(row, team="UTA")) == {"team": ("UTA", "PHX")}
        assert changes(box_score_stats(row), None, _stored(row, team="UTA")) == {}


@pytest.mark.unit
class TestCorrections:
    def test_only_the_lines_that_differ_are_to_be_stored(self):
        booker, other = _row(), _row(player_id=2)
        found, not_in_log = corrections(
            [booker, other], [_stored(booker, id=1, tov=3, fga=22), _stored(other, id=2)], THROUGH
        )

        (correction,) = found
        assert (correction.player_id, correction.game_id, correction.game_date) == (BOOKER, PHX_UTA, NOV_20)
        assert correction.changed == {"tov": (3, 4), "fga": (22, 21)}
        assert not correction.missing and correction.row is booker
        assert not_in_log == []

    def test_a_line_the_table_does_not_have_is_to_be_stored(self):
        """DeAndre Jordan's 2026-11-29: the log has it, the night's run dropped it."""
        jordan = _row(player_id=201599, game_id="0022600300", day="2026-11-29T00:00:00", team="NOP", minutes=0.0, PTS=0)
        found, _ = corrections([jordan], [], THROUGH)

        (correction,) = found
        assert correction.missing and correction.game_date == date(2026, 11, 29)

    def test_a_line_stored_before_its_game_was_known_is_found_by_date(self):
        row = _row()
        found, not_in_log = corrections([row], [_stored(row, game=False)], THROUGH)
        assert found == [] and not_in_log == []

        found, _ = corrections([row], [_stored(row, game=False, stl=0)], THROUGH)
        assert [c.changed for c in found] == [{"stl": (0, 1)}]

    def test_a_line_stored_under_another_night_is_to_be_moved(self):
        """Found by its game, with the same numbers: the night is part of the line too."""
        row = _row()
        found, not_in_log = corrections([row], [_stored(row, game_date=date(2026, 11, 25))], THROUGH)

        (correction,) = found
        assert correction.changed == {"game_date": (date(2026, 11, 25), NOV_20)}
        assert not correction.missing and correction.game_date == NOV_20
        assert not_in_log == []

    def test_a_stored_line_the_log_no_longer_has_is_reported_not_corrected(self):
        row = _row()
        retracted = _stored(_row(player_id=3), id=7)
        found, not_in_log = corrections([row], [_stored(row), retracted], THROUGH)
        assert found == [] and not_in_log == [retracted]

    @pytest.mark.parametrize("game_id", ["0012600005", "0032600001", "0042600101", "0052600101"])
    def test_other_season_types_are_left_alone(self, game_id):
        """Preseason, All-Star, playoffs and play-in: the log sends every type when asked for none."""
        assert corrections([_row(game_id=game_id)], [], THROUGH) == ([], [])

    def test_the_cup_final_is_a_fantasy_game(self):
        found, _ = corrections([_row(game_id="0062600001")], [], THROUGH)
        assert len(found) == 1

    def test_a_night_after_the_last_one_asked_for_is_left_alone(self):
        tonight = _row(day="2026-12-04T00:00:00")
        assert corrections([tonight], [], THROUGH) == ([], [])

    def test_a_repeated_row_and_one_without_a_player_or_a_date_count_for_nothing(self):
        row = _row()
        found, _ = corrections(
            [row, dict(row, TOV=9), _row(player_id=None), _row(player_id=4, day=None)], [_stored(row)], THROUGH
        )
        assert found == []


@pytest.mark.unit
class TestFirstNight:
    def test_the_earliest_fantasy_night_in_the_log(self):
        rows = [
            _row(game_id="0012600005", day="2026-10-08T00:00:00"),   # preseason
            _row(day="2026-10-21T00:00:00"),
            _row(player_id=2),
            _row(player_id=3, day="2026-12-04T00:00:00"),            # after `through`
        ]
        assert first_night(rows, THROUGH) == date(2026, 10, 21)

    def test_none_before_the_season_has_a_night(self):
        assert first_night([], THROUGH) is None
        assert first_night([_row(day="2026-12-04T00:00:00")], THROUGH) is None


@pytest.mark.unit
class TestLogRows:
    def test_a_frame_is_cut_to_the_columns_a_line_needs(self):
        frame = pd.DataFrame([{**_row(), "NBA_FANTASY_PTS": 48.9, "PTS_RANK": 12, "WL": "W"}])
        (row,) = log_rows(frame)
        assert set(row) == set(LOG_COLUMNS)
        assert (row["TOV"], row["GAME_ID"]) == (4, PHX_UTA)

    def test_an_empty_log_has_no_rows(self):
        assert log_rows(pd.DataFrame()) == []
        assert log_rows(None) == []
