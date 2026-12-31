"""Which stored box-score lines the NBA's game log has since changed.

The comparison behind tests/integration/test_game_log_corrections_pipeline.py,
on its own (pipelines/game_log_corrections.py).
"""

from datetime import date, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest
import structlog

from pipelines import game_log_corrections
from pipelines.game_log_corrections import (
    LOG_COLUMNS,
    changes,
    corrections,
    cup_finals_to_add,
    kept_from_box_score,
    log_rows,
    read_log_back,
)
from services.facts.game_logs import box_score_stats

NOV_20 = date(2026, 11, 20)
THROUGH = date(2026, 12, 3)
PHX_UTA = "0022600229"
BOOKER = 1626164


def _row(
    player_id=BOOKER, game_id=PHX_UTA, day="2026-11-20T00:00:00", team="PHX", minutes=36.4,
    matchup="PHX vs. UTA", **stats,
) -> dict:
    """One PlayerGameLogs row. Booker against Utah, as the log has it now."""
    line = {
        "PTS": 31, "REB": 4, "AST": 7, "STL": 1, "BLK": 0, "TOV": 4,
        "FGM": 11, "FGA": 21, "FG3M": 3, "FG3A": 8, "FTM": 6, "FTA": 6,
        "OREB": 1, "DREB": 3, "PF": 2, "PLUS_MINUS": 9,
    }
    line.update(stats)
    return {
        "GAME_ID": game_id, "GAME_DATE": day, "PLAYER_ID": player_id, "PLAYER_NAME": f"Player {player_id}",
        "TEAM_ABBREVIATION": team, "MATCHUP": matchup, "MIN": minutes, **line,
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
class TestANumberFromTheBoxScore:
    """A line settled from the box score (pipelines/box_score_settlement.py) notes what the log said.

    Booker's line holding 5 turnovers from the box score, where the log has 4.
    """

    def test_it_is_kept_while_the_log_still_says_the_noted_number(self):
        row = _row()
        stored = _stored(row, tov=5, game_log_says={"tov": 4})
        assert kept_from_box_score(box_score_stats(row), stored) == {"tov": 5}
        assert changes(box_score_stats(row), "PHX", stored) == {}

    def test_the_rest_of_the_line_still_follows_the_log(self):
        row = _row()
        stored = _stored(row, tov=5, ast=6, game_log_says={"tov": 4})
        assert changes(box_score_stats(row), "PHX", stored) == {"ast": (6, 7)}
        ((correction,), _) = corrections([row], [stored], THROUGH)
        assert correction.changed == {"ast": (6, 7)} and correction.kept == {"tov": 5}

    def test_the_line_takes_the_logs_number_again_once_the_log_moves(self):
        row = _row(TOV=3)
        stored = _stored(row, tov=5, game_log_says={"tov": 4})
        assert kept_from_box_score(box_score_stats(row), stored) == {}
        assert changes(box_score_stats(row), "PHX", stored) == {"tov": (5, 3), "game_log_says": ({"tov": 4}, None)}

    def test_a_log_that_comes_round_to_the_box_score_only_ends_the_note(self):
        row = _row(TOV=5)
        stored = _stored(row, tov=5, game_log_says={"tov": 4})
        assert changes(box_score_stats(row), "PHX", stored) == {"game_log_says": ({"tov": 4}, None)}
        ((correction,), _) = corrections([row], [stored], THROUGH)
        assert not correction.missing and correction.kept == {}

    def test_each_noted_stat_is_judged_on_its_own(self):
        row = _row(STL=2)
        stored = _stored(row, tov=5, stl=3, game_log_says={"tov": 4, "stl": 1})
        assert kept_from_box_score(box_score_stats(row), stored) == {"tov": 5}
        assert changes(box_score_stats(row), "PHX", stored) == {
            "stl": (3, 2), "game_log_says": ({"tov": 4, "stl": 1}, {"tov": 4}),
        }

    def test_a_line_with_no_note_is_compared_as_ever(self):
        row = _row()
        assert changes(box_score_stats(row), "PHX", _stored(row, tov=5, game_log_says=None)) == {"tov": (5, 4)}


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

    def test_a_line_stored_before_its_game_was_known_is_linked_once_the_game_is(self):
        """Right to the unit, and hanging on no game: written again so the upsert links it."""
        row = _row()
        found, not_in_log = corrections([row], [_stored(row, game=False)], THROUGH, known_games={PHX_UTA})

        (correction,) = found
        assert correction.changed == {"game": (None, PHX_UTA)}
        assert not correction.missing and correction.game_id == PHX_UTA
        assert not_in_log == []

    def test_a_line_that_has_its_game_is_not_written_again(self):
        row = _row()
        assert corrections([row], [_stored(row)], THROUGH, known_games={PHX_UTA}) == ([], [])

    def test_a_number_from_the_box_score_stays_on_a_line_that_is_linked(self):
        row = _row()
        settled = _stored(row, game=False, tov=5, game_log_says={"tov": 4})
        (correction,) = corrections([row], [settled], THROUGH, known_games={PHX_UTA})[0]
        assert correction.changed == {"game": (None, PHX_UTA)} and correction.kept == {"tov": 5}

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


SAS_BOS = "0062600001"
DEC_11 = date(2026, 12, 11)


def _final(player_id: int, team: str, pts: int) -> dict:
    """A line of the 2026 Cup final, Boston at San Antonio's end of a neutral floor."""
    matchup = "SAS vs. BOS" if team == "SAS" else "BOS @ SAS"
    return _row(player_id=player_id, game_id=SAS_BOS, day="2026-12-11T00:00:00", team=team, matchup=matchup, PTS=pts)


@pytest.mark.unit
class TestTheCupFinal:
    """The one fantasy game the schedule can miss: its game is made from its own lines."""

    LINES = [_final(1, "SAS", 30), _final(2, "SAS", 15), _final(3, "BOS", 14), _final(4, "BOS", 22)]

    def test_its_game_is_made_from_its_lines(self):
        games, unreadable = cup_finals_to_add(self.LINES, DEC_11, set())

        assert games == [{
            "game_id": SAS_BOS, "game_date": DEC_11, "season": "2026-27", "season_type": "cup_final",
            "home_team": "SAS", "away_team": "BOS", "home_score": 45, "away_score": 36, "status": "final",
        }]
        assert unreadable == []

    def test_a_final_the_schedule_brought_is_left_to_it(self):
        assert cup_finals_to_add(self.LINES, DEC_11, {SAS_BOS}) == ([], [])

    def test_a_regular_season_game_is_never_made_here(self):
        """game_schedule marks those final, under rules a night's log row does not meet."""
        assert cup_finals_to_add([_row(), _row(player_id=2, team="UTA", matchup="UTA @ PHX")], DEC_11, set()) == ([], [])

    def test_a_final_later_than_the_nights_read_waits(self):
        assert cup_finals_to_add(self.LINES, DEC_11 - timedelta(days=1), set()) == ([], [])

    def test_a_final_with_one_teams_lines_waits_and_is_named(self):
        assert cup_finals_to_add(self.LINES[:2], DEC_11, set()) == ([], [SAS_BOS])

    def test_a_final_with_no_winner_waits_and_is_named(self):
        level = [_final(1, "SAS", 36), _final(3, "BOS", 14), _final(4, "BOS", 22)]
        assert cup_finals_to_add(level, DEC_11, set()) == ([], [SAS_BOS])


OPENING_NIGHT = date(2026, 10, 20)
DEC_2 = date(2026, 12, 2)


class _Log:
    """The log as stats.nba.com would send it: a line a night, and the requests that were made for it."""

    def __init__(self, fails=lambda start, end, asked: False):
        self.asked: list[tuple[date, date]] = []
        self.fails = fails

    def __call__(self, start: date, end: date) -> pd.DataFrame:
        self.asked.append((start, end))
        if self.fails(start, end, len(self.asked)):
            raise ConnectionError("Failed to perform, curl: (56) BoringSSL SSL_read: BAD_DECRYPT")
        nights = [start + timedelta(days=n) for n in range((end - start).days + 1)]
        return pd.DataFrame([_row(day=f"{night.isoformat()}T00:00:00") for night in nights])

    def spans(self) -> list[int]:
        return [(end - start).days + 1 for start, end in self.asked]


def _read(log: _Log, since: date = OPENING_NIGHT, through: date = DEC_2):
    return read_log_back(log, since, through, structlog.get_logger())


def _nights(read) -> list[str]:
    return [row["GAME_DATE"][:10] for row in read.rows]


@pytest.mark.unit
class TestReadLogBack:
    def test_a_week_at_a_time_from_the_newest_night_to_the_seasons_first(self):
        log = _Log()

        read = _read(log)

        assert log.asked[0] == (date(2026, 11, 26), DEC_2)
        assert log.asked[1] == (date(2026, 11, 19), date(2026, 11, 25))
        # 44 nights: six weeks and the two nights left at the season's start.
        assert log.spans() == [7, 7, 7, 7, 7, 7, 2]
        assert log.asked[-1] == (OPENING_NIGHT, date(2026, 10, 21))
        assert (read.reached, read.cut_short, read.requests) == (OPENING_NIGHT, None, 7)
        # Every night once, newest first.
        assert len(read.rows) == 44 == len(set(_nights(read)))
        assert _nights(read)[0] == "2026-11-26" and set(read.rows[0]) == set(LOG_COLUMNS)

    def test_a_span_that_fails_is_asked_for_as_fewer_nights_from_then_on(self):
        """A week is too much for the connection: what broke one week is not tried on the next."""
        log = _Log(fails=lambda start, end, asked: (end - start).days + 1 > 3)

        read = _read(log, since=date(2026, 11, 20))

        assert log.spans() == [7, 3, 3, 3, 3, 1]
        assert (read.reached, read.cut_short) == (date(2026, 11, 20), None)
        assert len(read.rows) == 13 == len(set(_nights(read)))

    def test_a_single_night_is_asked_for_twice(self):
        log = _Log(fails=lambda start, end, asked: asked in (1, 2, 3))

        read = _read(log, since=date(2026, 11, 29))

        # A week of four nights, then two, then the newest night: the third
        # failure is that night's first, and its second ask is answered.
        assert log.asked == [
            (date(2026, 11, 29), DEC_2), (date(2026, 12, 1), DEC_2), (DEC_2, DEC_2), (DEC_2, DEC_2),
            (date(2026, 12, 1), date(2026, 12, 1)), (date(2026, 11, 30), date(2026, 11, 30)),
            (date(2026, 11, 29), date(2026, 11, 29)),
        ]
        assert (read.reached, read.cut_short) == (date(2026, 11, 29), None)

    def test_a_night_that_fails_twice_ends_the_pass_with_what_was_read(self):
        """The newest week is read; nothing that reaches back before Nov 26 is."""
        log = _Log(fails=lambda start, end, asked: start < date(2026, 11, 26))

        read = _read(log)

        assert log.spans() == [7, 7, 3, 1, 1]
        assert read.reached == date(2026, 11, 26) and read.requests == 5
        assert read.cut_short.startswith("ConnectionError: Failed to perform, curl: (56)")
        assert sorted(_nights(read)) == [f"2026-11-{day}" for day in range(26, 31)] + ["2026-12-01", "2026-12-02"]

    def test_an_api_that_answers_nothing_is_given_up_on_after_four_requests(self):
        log = _Log(fails=lambda start, end, asked: True)

        read = _read(log)

        assert log.spans() == [7, 3, 1, 1]
        assert (read.rows, read.reached) == ([], None) and read.cut_short

    def test_no_request_is_made_once_the_time_is_spent(self, monkeypatch):
        """Each answer takes 100 s: the third request would start after the 240 s the pass has."""
        clock = iter(range(0, 10_000, 100))
        monkeypatch.setattr(
            game_log_corrections, "time", SimpleNamespace(monotonic=lambda: next(clock), sleep=lambda _: None)
        )
        log = _Log()

        read = _read(log)

        # Started at 0; asked at 100 and 200, and at 300 the time is spent.
        assert log.spans() == [7, 7]
        assert read.reached == date(2026, 11, 19)
        assert read.cut_short == "out of time after 240 s"

    def test_requests_are_spaced_out(self, monkeypatch):
        pauses: list[float] = []
        monkeypatch.setattr(game_log_corrections, "PAUSE_BETWEEN_READS", 0.6)
        monkeypatch.setattr(game_log_corrections, "time", SimpleNamespace(monotonic=lambda: 0.0, sleep=pauses.append))

        _read(_Log(fails=lambda start, end, asked: asked == 2), since=date(2026, 11, 20))

        # Before every request but the first, a failed one's successor included.
        assert pauses == [0.6, 0.6, 0.6]

    def test_one_night_is_one_request(self):
        log = _Log()

        read = _read(log, since=DEC_2)

        assert log.asked == [(DEC_2, DEC_2)] and read.reached == DEC_2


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
