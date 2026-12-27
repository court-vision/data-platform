"""Notes in season: when a note is in force.

A note has a games part (a return date, or a season written off) and a role
part (minutes, a share of the offense), and each ends on its own. What the
projection does with one that is in force is the pricing engine's.
"""

from datetime import date, datetime, timedelta

import pytest

from services.live_notes import ENDED, IN_FORCE, REVIEW_DUE, Note, standing

pytestmark = pytest.mark.unit

D = date(2026, 11, 16)
WRITTEN = datetime(2026, 11, 16, 9, 0)           # a Monday morning, Eastern
STAR, FILL_IN = 1, 3


def _day(n: int) -> date:
    return D + timedelta(days=n)


def _note(**over) -> Note:
    base = dict(id=7, player_id=STAR, kind="injury_current", written=WRITTEN, review_date=_day(14))
    return Note(**(base | over))


def _tip(day: date, hour: int = 19) -> datetime:
    return datetime(day.year, day.month, day.day, hour, 0)


# ---- how a note stands ----------------------------------------------------------------


class TestStanding:
    def test_a_return_date_holds_until_he_plays(self):
        note = _note(return_date=_day(22))
        # His last game was the night before it was written: that is the game he was hurt in
        out = standing(note, _day(1), {STAR: _tip(_day(-1))})
        assert (out.state, out.games, out.role, out.reasons) == (IN_FORCE, True, False, ())
        # He played after it was written: the note said he would not, and is spent
        back = standing(note, _day(4), {STAR: _tip(_day(3))})
        assert (back.state, back.games) == (ENDED, False) and "he played on 2026-11-19" in back.reasons[0]

    def test_a_note_written_the_night_he_was_hurt_is_not_spent_by_that_game(self):
        late = _note(return_date=_day(22), written=datetime(2026, 11, 16, 23, 30))
        assert standing(late, _day(1), {STAR: _tip(D)}).games is True
        # Written that morning, with him playing that night after all
        early = _note(return_date=_day(22))
        assert standing(early, _day(1), {STAR: _tip(D)}).games is False

    def test_a_return_date_that_passes_with_him_still_out_is_no_longer_believed(self):
        note = _note(return_date=_day(5))
        assert standing(note, _day(5), {}).games is True
        late = standing(note, _day(6), {})
        assert (late.state, late.games) == (ENDED, False) and "passed with him still out" in late.reasons[0]
        # A season written off has no date to pass
        assert standing(_note(games=0), _day(13), {}).games is True

    def test_the_role_part_ends_at_its_date_or_when_the_teammate_plays(self):
        note = _note(player_id=FILL_IN, kind="role", minutes=32.0, until_date=_day(10), depends_on=STAR)
        assert standing(note, _day(10), {STAR: _tip(_day(-1))}).role is True
        dated = standing(note, _day(11), {})
        assert (dated.state, dated.role) == (ENDED, False) and "ran through 2026-11-26" in dated.reasons[0]
        teammate = standing(note, _day(6), {STAR: _tip(_day(5))})
        assert teammate.role is False and "teammate it depended on played on 2026-11-21" in teammate.reasons[0]
        # His own games do not end a role note: he is the one playing the role
        assert standing(note, _day(6), {FILL_IN: _tip(_day(5))}).role is True

    def test_each_part_ends_on_its_own(self):
        # Back on a minutes limit: the return date is spent by his first game, the limit runs on
        note = _note(kind="injury_return", return_date=_day(4), minutes=24.0, until_date=_day(18), review_date=_day(20))
        out = standing(note, _day(6), {STAR: _tip(_day(4))})
        assert (out.state, out.games, out.role) == (IN_FORCE, False, True)
        assert len(out.reasons) == 1

    def test_every_note_expires_at_its_review_date(self):
        note = _note(games=0, minutes=30.0)
        assert standing(note, _day(14), {}).in_force
        due = standing(note, _day(15), {})
        assert (due.state, due.games, due.role) == (REVIEW_DUE, False, False)
        assert "read again since 2026-11-30" in due.reasons[0]

    def test_a_note_says_which_parts_it_has(self):
        assert _note(return_date=_day(3)).has_games_part and not _note(return_date=_day(3)).has_role_part
        assert _note(games=0).out_for_season and not _note(games=40).has_games_part
        assert _note(usage=1.1).has_role_part
