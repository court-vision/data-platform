"""When a game line takes the box score's number, and when it gives it back.

The rules of pipelines/box_score_settlement.py on their own: books of season
rows and game lines in, rewrites out. The tables and the two real box scores
are tests/integration/test_box_score_settlement_pipeline.py.

The player is Ty Jerome as the tables had him on 2026-12-08: the game log gave
him 2 turnovers against the Lakers on 2026-11-29, the season totals counted 3.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

import pytest
import structlog

from pipelines.box_score_settlement import (
    AT_REST,
    Book,
    BoxScores,
    Line,
    SeasonRow,
    open_book,
    release,
    settle,
    steps,
    wanted,
)

pytestmark = pytest.mark.unit

JEROME, COWARD = 1629660, 1642900
LAL_MEM, MEM_SAC, MEM_DAL = "0022600302", "0022600286", "0022600318"
NOV_27, NOV_29, DEC_1 = date(2026, 11, 27), date(2026, 11, 29), date(2026, 12, 1)
NIGHT = date(2026, 12, 3)
SINCE = NIGHT - timedelta(days=13)
NOW = datetime(2026, 12, 4, 6, 30)
LONG_AGO = NOW - timedelta(days=3)

ZERO = dict.fromkeys(("pts", "reb", "ast", "stl", "blk", "tov", "fgm", "fga", "fg3m", "fg3a", "ftm", "fta"), 0)


def _stats(**stats) -> dict:
    return {**ZERO, "pts": 11, "reb": 3, "ast": 4, "fgm": 4, "fga": 15, "fg3m": 1, "fg3a": 7, "ftm": 2, "fta": 2, **stats}


def _line(id: int, game_id, day: date, note=None, written: datetime = LONG_AGO, stored: datetime | None = None, **stats) -> Line:
    return Line(id, game_id, day, _stats(**stats), dict(note or {}), stored or written, written)


def _rows(lines: list[Line], *extra: dict) -> list[SeasonRow]:
    """A season row after each line, holding the lines so far plus what the totals count beyond them.

    `extra[i]` is added to the totals from row `i` on: {"tov": 1} at index 1 is
    a turnover the totals have counted since the second game.
    """
    rows, totals = [], dict(ZERO)
    for index, line in enumerate(sorted(lines, key=lambda line: line.game_date)):
        for stat in ZERO:
            totals[stat] += line.stats[stat] + (extra[index].get(stat, 0) if index < len(extra) else 0)
        rows.append(SeasonRow(line.game_date, index + 1, dict(totals)))
    return rows


def _jerome(**lal_mem) -> tuple[Book, Line]:
    """Three games, the totals a turnover ahead of his lines since the second."""
    lines = [
        _line(1, MEM_SAC, NOV_27, tov=1),
        _line(2, LAL_MEM, NOV_29, tov=2, **lal_mem),
        _line(3, MEM_DAL, DEC_1, tov=0),
    ]
    book = open_book(JEROME, _rows(lines, {}, {"tov": 1}), lines)
    assert book is not None and book.gap["tov"] == 1
    return book, lines[1]


def _source(name: str, games: dict):
    """A box score source: {game id: {stat: number}} over the stored line's own numbers, None for a game it cannot read."""
    asked: list[str] = []

    def box_line(book: Book, line: Line):
        asked.append(line.game_id)
        said = games.get(line.game_id, {})
        return None if said is None else {**line.stats, **said}

    return (name, box_line), asked


class TestSettling:
    def test_a_line_takes_the_box_scores_number_when_the_season_total_counted_it(self):
        book, line = _jerome()
        nba, asked = _source("nba", {LAL_MEM: {"tov": 3}})

        outcome = settle([book], SINCE, NOW, [nba])

        assert asked == [LAL_MEM], "only the game the total moved for"
        (rewrite,) = outcome.rewrites
        assert (rewrite.player_id, rewrite.line, rewrite.source) == (JEROME, line, "nba")
        assert rewrite.changed == {"tov": (2, 3)}
        assert line.stats["tov"] == 3 and line.note == {"tov": 2}, "the log's number is noted"
        assert book.gap["tov"] == 0 and not outcome.unsettled
        assert (outcome.compared, outcome.with_a_gap) == (1, 1)

        again = settle([book], SINCE, NOW + timedelta(days=1), [nba])
        assert not again.rewrites and asked == [LAL_MEM], "settled is settled: nothing is asked twice"

    def test_not_until_the_line_has_stood_two_nights(self):
        """Most gaps are one feed a day ahead with a correction, and close on their own."""
        book, line = _jerome()
        line.updated_at = NOW - AT_REST + timedelta(minutes=1)
        nba, asked = _source("nba", {LAL_MEM: {"tov": 3}})

        outcome = settle([book], SINCE, NOW, [nba])

        assert not outcome.rewrites and not asked and outcome.waiting == 1
        assert settle([book], SINCE, NOW + timedelta(minutes=2), [nba]).rewrites

    def test_a_box_score_that_agrees_with_the_log_leaves_the_line_and_the_next_one_is_asked(self):
        book, line = _jerome()
        nba, asked_nba = _source("nba", {})
        espn, asked_espn = _source("espn", {LAL_MEM: {"tov": 3}})

        outcome = settle([book], SINCE, NOW, [nba, espn])

        assert asked_nba == [LAL_MEM] and asked_espn == [LAL_MEM]
        assert [(r.source, r.changed) for r in outcome.rewrites] == [("espn", {"tov": (2, 3)})]

    def test_the_second_box_score_is_not_asked_when_the_first_settles_it(self):
        book, _ = _jerome()
        nba, _ = _source("nba", {LAL_MEM: {"tov": 3}})
        espn, asked_espn = _source("espn", {LAL_MEM: {"tov": 3}})
        assert settle([book], SINCE, NOW, [nba, espn]).rewrites and not asked_espn

    def test_what_no_box_score_settles_is_reported_with_what_each_said(self):
        book, line = _jerome()
        nba, _ = _source("nba", {LAL_MEM: None})
        espn, _ = _source("espn", {LAL_MEM: {"tov": 4}})

        outcome = settle([book], SINCE, NOW, [nba, espn])

        assert not outcome.rewrites and line.stats["tov"] == 2 and line.note == {}
        assert outcome.unsettled == [{
            "player_id": JEROME,
            "games": [LAL_MEM],
            "game_dates": ["2026-11-29"],
            "total_counts": {"tov": "+1"},
            "lines": [{"tov": 2}],
            # Unreadable, and one that has neither the log's number nor the total's.
            "box_scores": {"nba": None, "espn": [{"tov": 4}]},
        }]

    def test_a_number_the_box_score_has_differently_and_the_totals_do_not_is_left(self):
        """The box score against the log, with the total on the log's side: not this pass's business."""
        book, line = _jerome()
        nba, _ = _source("nba", {LAL_MEM: {"tov": 3, "reb": 4}})

        (rewrite,) = settle([book], SINCE, NOW, [nba]).rewrites

        assert rewrite.changed == {"tov": (2, 3)} and line.stats["reb"] == 3

    def test_a_box_score_line_that_is_plainly_another_players_settles_nothing(self):
        """ESPN's athlete under a wrong id: the turnovers happen to fit, nothing else is his game."""
        book, line = _jerome()
        espn, _ = _source("espn", {LAL_MEM: {"tov": 3, "pts": 27, "reb": 8, "ast": 6, "fgm": 5, "fga": 13, "ftm": 14, "fta": 16, "fg3m": 3, "fg3a": 6}})

        outcome = settle([book], SINCE, NOW, [espn])

        assert not outcome.rewrites and line.stats["tov"] == 2 and len(outcome.unsettled) == 1

    def test_a_step_the_other_way_from_the_gap_or_with_no_gap_is_not_asked_about(self):
        """A season row written before a correction the next row took: the rows step apart and back."""
        lines = [_line(1, MEM_SAC, NOV_27), _line(2, LAL_MEM, NOV_29), _line(3, MEM_DAL, DEC_1)]
        book = open_book(JEROME, _rows(lines, {}, {"tov": 1}, {"tov": -1}), lines)
        assert book.gap["tov"] == 0
        assert [step.off for step in steps(book, SINCE)] == [{"tov": -1}, {"tov": 1}]
        nba, asked = _source("nba", {LAL_MEM: {"tov": 1}})

        outcome = settle([book], SINCE, NOW, [nba])

        assert not asked and not outcome.rewrites and outcome.with_a_gap == 0

    def test_a_step_larger_than_the_gap_is_not_asked_about(self):
        lines = [_line(1, MEM_SAC, NOV_27), _line(2, LAL_MEM, NOV_29), _line(3, MEM_DAL, DEC_1)]
        book = open_book(JEROME, _rows(lines, {}, {"tov": 2}, {"tov": -1}), lines)
        assert book.gap["tov"] == 1
        assert [wanted(step) for step in steps(book, SINCE)] == [{}, {}]

    def test_a_step_before_the_window_is_not_asked_about(self):
        book, _ = _jerome()
        nba, asked = _source("nba", {LAL_MEM: {"tov": 3}})
        assert not settle([book], NOV_29 + timedelta(days=1), NOW, [nba]).rewrites and not asked

    def test_two_games_between_two_rows_are_asked_about_together(self):
        """A night read late: one season row for two games, and the box scores must account for the step between them."""
        lines = [_line(1, MEM_SAC, NOV_27, tov=1), _line(2, LAL_MEM, NOV_29, tov=2), _line(3, MEM_DAL, DEC_1)]
        rows = _rows(lines, {}, {"tov": 1})
        del rows[0]
        book = open_book(JEROME, rows, lines)
        nba, asked = _source("nba", {MEM_SAC: {}, LAL_MEM: {"tov": 3}})

        (rewrite,) = settle([book], SINCE, NOW, [nba]).rewrites

        assert asked == [MEM_SAC, LAL_MEM] and rewrite.line.game_id == LAL_MEM

    def test_a_line_with_no_game_has_no_box_score(self):
        lines = [_line(1, MEM_SAC, NOV_27), _line(2, None, NOV_29, tov=2)]
        book = open_book(JEROME, _rows(lines, {}, {"tov": 1}), lines)
        nba = BoxScores("nba", lambda game_id: pytest.fail("no game to ask for"), structlog.get_logger())

        outcome = settle([book], SINCE, NOW, [(nba.name, nba.line)])

        assert not outcome.rewrites and outcome.unsettled[0]["box_scores"] == {"nba": None}

    def test_half_a_correction_is_not_taken(self):
        """Points without the basket they came from would leave a line that cannot be a game."""
        lines = [_line(1, MEM_SAC, NOV_27), _line(2, LAL_MEM, NOV_29)]
        book = open_book(JEROME, _rows(lines, {}, {"pts": 2, "fgm": 1}), lines)
        # The box score has the points, and a made shot the totals would need two of.
        nba, _ = _source("nba", {LAL_MEM: {"pts": 13, "fgm": 6}})

        outcome = settle([book], SINCE, NOW, [nba])

        assert not outcome.rewrites and lines[1].stats["pts"] == 11
        assert outcome.unsettled[0]["box_scores"] == {"nba": [{"pts": 13, "fgm": 6}]}

    def test_a_whole_correction_is_taken_together(self):
        lines = [_line(1, MEM_SAC, NOV_27), _line(2, LAL_MEM, NOV_29)]
        book = open_book(JEROME, _rows(lines, {}, {"pts": 2, "fgm": 1, "fga": 1}), lines)
        nba, _ = _source("nba", {LAL_MEM: {"pts": 13, "fgm": 5, "fga": 16}})

        (rewrite,) = settle([book], SINCE, NOW, [nba]).rewrites

        assert rewrite.changed == {"pts": (11, 13), "fgm": (4, 5), "fga": (15, 16)}
        assert rewrite.line.note == {"pts": 11, "fgm": 4, "fga": 15}

    def test_the_newest_games_are_asked_about_first_whoever_they_are(self):
        jerome, _ = _jerome()
        newer = [_line(7, MEM_SAC, NOV_27), _line(8, MEM_DAL, DEC_1, stl=1)]
        coward = open_book(COWARD, _rows(newer, {}, {"stl": 1}), newer)
        nba, asked = _source("nba", {LAL_MEM: {"tov": 3}, MEM_DAL: {"stl": 2}})

        outcome = settle([jerome, coward], SINCE, NOW, [nba])

        assert asked == [MEM_DAL, LAL_MEM]
        assert [r.player_id for r in outcome.rewrites] == [COWARD, JEROME]

    def test_a_player_whose_rows_and_lines_count_different_games_is_left_out(self):
        lines = [_line(1, MEM_SAC, NOV_27), _line(2, LAL_MEM, NOV_29)]
        assert open_book(JEROME, _rows(lines)[:1], lines) is None
        assert open_book(JEROME, [], lines) is None


class TestGivingItBack:
    def _settled(self) -> tuple[Book, Line]:
        book, line = _jerome()
        nba, _ = _source("nba", {LAL_MEM: {"tov": 3}})
        assert settle([book], SINCE, NOW, [nba]).rewrites
        line.updated_at = LONG_AGO
        return book, line

    def test_a_settled_line_stays_while_the_total_counts_it(self):
        book, line = self._settled()
        assert release(book, NOW) == [] and line.note == {"tov": 2}

    def test_the_line_goes_back_to_the_log_when_the_total_comes_round_to_it(self):
        book, line = self._settled()
        book.gap["tov"] = -1  # the leaders feed has taken the turnover back

        (rewrite,) = release(book, NOW)

        assert rewrite.source is None and rewrite.changed == {"tov": (3, 2)}
        assert line.stats["tov"] == 2 and line.note == {} and book.gap["tov"] == 0
        assert line.updated_at == NOW, "and is not asked about again until it has stood"

    def test_not_on_a_night_one_of_his_lines_was_corrected(self):
        """The log took a turnover off another game today; the totals may follow tomorrow."""
        book, line = self._settled()
        book.gap["tov"] = -1
        other = book.lines[0]
        other.updated_at = NOW - timedelta(hours=1)

        assert release(book, NOW) == [] and line.stats["tov"] == 3

        other.created_at = other.updated_at  # stored today, not corrected: tonight's game
        assert release(book, NOW)

    def test_a_note_for_a_number_the_line_no_longer_holds_is_dropped(self):
        """A history load wrote the line whole from the log and left the note."""
        book, line = self._settled()
        line.stats["tov"] = 2
        book.gap["tov"] = 1

        (rewrite,) = release(book, NOW)

        assert rewrite.changed == {} and line.note == {} and book.gap["tov"] == 1

    def test_part_of_a_made_shot_is_not_given_back(self):
        """The box score added a made two. The leaders feed then makes two of another game's threes twos.

        The log has not followed yet, so the totals are two points and two
        threes under his lines: for the points alone that looks like the
        total coming round, and without the field goal the line would be 11
        points on five makes.
        """
        lines = [
            _line(1, MEM_SAC, NOV_27, fg3m=3, pts=13),
            _line(2, LAL_MEM, NOV_29, pts=13, fgm=5, fga=16, note={"pts": 11, "fgm": 4, "fga": 15}),
        ]
        book = open_book(JEROME, _rows(lines), lines)
        book.gap.update(pts=-2, fg3m=-2)

        assert release(book, NOW) == []
        assert lines[1].stats["pts"] == 13 and lines[1].note == {"pts": 11, "fgm": 4, "fga": 15}
        assert book.gap["pts"] == -2

        # Nor the make without its points: a two of another game's became a three
        # and the totals took back half of this one.
        book.gap.update(pts=-1, fgm=-1, fg3m=1)

        assert release(book, NOW) == [] and lines[1].stats["fgm"] == 5

        book.gap.update(pts=-2, fg3m=0, fgm=-1, fga=-1)  # the total has taken the whole shot back

        (rewrite,) = release(book, NOW)

        assert rewrite.changed == {"pts": (13, 11), "fgm": (5, 4), "fga": (16, 15)}
        assert lines[1].note == {} and not any(book.gap.values())

    def test_a_line_settled_again_still_notes_what_the_log_said(self):
        book, line = self._settled()
        book.rows[1].totals["tov"] += 1
        book.rows[2].totals["tov"] += 1
        book.gap["tov"] = 1
        nba, _ = _source("nba", {LAL_MEM: {"tov": 4}})

        (rewrite,) = settle([book], SINCE, NOW, [nba]).rewrites

        assert rewrite.changed == {"tov": (3, 4)} and line.note == {"tov": 2}


class TestBoxScores:
    def test_a_game_is_read_once_however_many_players_are_asked_about(self):
        read = []
        boxes = BoxScores("nba", lambda game_id: read.append(game_id) or {JEROME: {"tov": 3}}, structlog.get_logger())
        jerome, line = _jerome()
        coward = Book(COWARD, [], [])

        assert boxes.line(jerome, line) == {"tov": 3}
        assert boxes.line(coward, line) is None, "the box score does not have him"
        assert read == [LAL_MEM] and boxes.games_read == 1

    def test_only_so_many_games_a_night(self):
        boxes = BoxScores("nba", lambda game_id: {JEROME: {"tov": 3}}, structlog.get_logger(), limit=1)
        jerome, line = _jerome()

        assert boxes.line(jerome, line) is not None
        assert boxes.line(jerome, jerome.lines[0]) is None and boxes.not_asked == 1
        assert boxes.line(jerome, line) is not None, "a game already read is still answered"

    def test_a_read_that_fails_is_no_box_score_tonight(self):
        def read(game_id):
            raise ConnectionError("curl: (28) Operation timed out")

        with structlog.testing.capture_logs() as logs:
            boxes = BoxScores("espn", read, structlog.get_logger())
            jerome, line = _jerome()
            assert boxes.line(jerome, line) is None and boxes.line(jerome, line) is None

        assert [(log["event"], log["source"], log["game_id"]) for log in logs] == [
            ("box_score_unavailable", "espn", LAL_MEM),
        ], "asked once, and said so"
