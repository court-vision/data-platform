"""
How sure a chance to play may be, and how it is fitted (fits/live_projection_chances.py): what a past
season's injury reports are read as, the players a morning counts and the games they went on to play,
and the shares and chances fitted on them.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, timedelta

import pytest

from fits.live_projection_chances import (
    MIN_PLAYERS,
    Error,
    NextGames,
    Reports,
    carried_over,
    combine,
    errors,
    fit_chances,
    fit_role_shares,
    fit_second_nights,
    fit_words,
    hold_out,
    next_games,
    without,
)
from fits.live_projection_model import BUCKETS, HORIZON, PRE_DEBUT, VOLUME_KEYS, Coefficients
from services.live_projection_shapes import LINE_KEYS, BoxLine, Word

pytestmark = pytest.mark.unit

OPENING = date(2025, 10, 22)
OUT, FILED = Word(was_out=True), Word(filed=True)


def _day(n: int) -> date:
    return OPENING + timedelta(days=n)


def _coeffs(**over) -> Coefficients:
    """A curve of 0.9 for a healthy player and 0.5 for one who has missed games."""
    base = dict(
        plays=((0.9,) * (HORIZON + 1),) + ((0.5,) * (HORIZON + 1),) * (BUCKETS - 1),
        played_once_back=(0.8,) * BUCKETS,
        lean_prior_share=0.0, lean_attendance=0.0, mean_prior_share=0.7, mean_attendance=0.85,
        minutes_prior_games=0.0, minutes_half_life=0.0, situation_slope=0.0, own_slope_ridge=0.0,
        usage_slope=0.0, development={},
        prior_weights={k: 400.0 for k in VOLUME_KEYS} | {"fg2": 300.0, "fg3": 300.0, "ft": 150.0},
    )
    return Coefficients(**(base | over))


def _rows(n: int, playing: int, *, streak=0, minutes=30.0, word=Word(), games=1, season=2026) -> list[NextGames]:
    """`n` players alike, the first `playing` of whom played each of their next `games`."""
    return [NextGames(season=season, streak=streak, minutes=minutes, lean=1.0, played=(i < playing,) * games, words=(word,))
            for i in range(n)]


# ---- the reports ---------------------------------------------------------------------------------

HEADER = "report_day,game_date,team,submitted,name,status\n"


def _reports(tmp_path, *rows: str) -> Reports:
    path = tmp_path / "reports_2026.csv"
    path.write_text(HEADER + "".join(f"{r}\n" for r in rows))
    return Reports.read(path, {1: "Victor Wembanyama", 2: "Luka Dončić", 3: "Luka Doncic"}, playing=[1, 2])


def test_a_report_says_who_is_named_and_which_teams_have_not_filed(tmp_path):
    reports = _reports(
        tmp_path,
        "2025-11-10,2025-11-10,SAS,1,Victor Wembanyama,out",
        "2025-11-12,2025-11-12,SAS,1,Victor Wembanyama,available",
        "2025-11-12,2025-11-12,DAL,0,,",
        "2025-11-12,2025-11-12,SAS,1,Somebody Unknown,out",
        "2025-11-13,2025-11-14,DAL,1,Luka Doncic,questionable",
    )
    was, now, eve, ahead = (date(2025, 11, d) for d in (10, 12, 13, 14))

    assert reports.word(now, now, was, 1, "SAS") == Word(was_out=True, filed=True, available=True)
    # his team has filed without him, or has not filed; nothing listed him for the last game
    assert reports.word(now, now, was, 9, "SAS") == Word(filed=True)
    assert reports.word(now, now, was, 2, "DAL") == Word()
    # a doubt is his status's to price, and a report that does not cover the game says nothing
    assert reports.word(eve, ahead, now, 2, "DAL") is None
    assert reports.word(now, ahead, now, 1, "SAS") is None
    # two players share the name: it is the one with a line that season
    assert (eve, ahead, 3) not in reports.status and reports.listed[(2, "DAL")] == ahead


# ---- the players of a morning --------------------------------------------------------------------

def _line(pid: int, team: str, n: int, minutes: int) -> BoxLine:
    return BoxLine(player_id=pid, team=team, game_id=f"{team}{n:03d}", game_date=_day(n),
                   minutes=minutes, stats={k: 1.0 for k in LINE_KEYS})


def _filed(*games: int) -> Reports:
    reports = Reports()
    for n in games:
        reports.covers |= {(_day(n), _day(n)), (_day(n - 1), _day(n))}
    return reports


def test_a_morning_counts_who_is_still_on_the_team_and_the_games_he_went_on_to_play():
    days = [2 * i for i in range(10)]
    lines = [_line(1, "SAS", n, 34) for n in days if n not in (14, 16)]
    lines += [_line(2, "SAS", n, 30) for n in days[:6]] + [_line(3, "SAS", n, 20) for n in days[:6]]
    lines += [_line(4, "SAS", n, 28) for n in days]
    reports = _filed(14)
    reports.listed[(3, "SAS")] = _day(18)

    rows = next_games(2026, [_day(14)], lines, {}, reports, _coeffs())

    # Player 2 has no line after the sixth game and no place on a report: nothing says he is still there
    assert [(r.streak, r.played) for r in rows] == [(0, (False, False, True)), (1, (False,) * 3), (0, (True,) * 3)]
    assert all(r.words == (Word(filed=True),) * 2 and r.season == 2026 for r in rows)
    # They play every other day, and none of them has had a back-to-back
    assert all(r.second == (False,) * 3 and r.nights == (0, 0) and r.age is None for r in rows)
    # A game no report covers is no one's
    assert next_games(2026, [_day(14)], lines, {}, _filed(16), _coeffs()) == []


# ---- the fit -------------------------------------------------------------------------------------

def test_the_shares_are_what_the_bench_played_of_what_the_curve_gave_it():
    rows = [
        *_rows(100, 45, minutes=4.0), *_rows(100, 72, minutes=10.0), *_rows(100, 99, minutes=16.0),
        *_rows(100, 10, minutes=30.0),              # a regular's is 1 by construction
        *_rows(100, 0, minutes=4.0, streak=2),      # one who missed the last game says nothing of the bench
        *_rows(MIN_PLAYERS - 1, 0, minutes=7.0),    # too few to measure
    ]
    coeffs = fit_role_shares(rows, _coeffs())
    assert coeffs.role_minutes == (4.0, 10.0, 16.0, 20.0)
    assert coeffs.role_shares == (0.5, 0.8, 1.0, 1.0)


def test_a_game_counts_at_the_minutes_its_share_is_read_at():
    # ten minutes a night this season and four of late: the next game is read at the four, a far one at the ten
    near = _coeffs(near_memory=1.0, near_memory_half_life=1.0)
    rows = [replace(r, near=4.0, played=(i < 45, i < 72)) for i, r in enumerate(_rows(100, 0, minutes=10.0, games=2))]
    assert [r.minutes_at(game, near) for r in rows[:1] for game in (0, 1, 60)] == [4.0, 7.0, pytest.approx(10.0)]
    coeffs = fit_role_shares(rows, near)
    assert (coeffs.role_minutes, coeffs.role_shares) == ((4.0, 7.0, 20.0), (0.5, 0.8, 1.0))
    assert rows[0].share(coeffs).at(0) == 0.5
    # with no near memory every game is read at the season's
    assert fit_role_shares([replace(r, near=None) for r in rows], _coeffs()).role_minutes == (10.0, 20.0)


def test_each_word_is_the_share_who_played_and_too_few_take_the_bucket_before():
    rows = [
        *_rows(100, 97, word=FILED), *_rows(100, 90),
        *_rows(100, 90, streak=1, word=replace(OUT, filed=True)), *_rows(100, 20, streak=1, word=OUT),
        *_rows(100, 60, streak=1, word=FILED), *_rows(100, 95, streak=1, word=replace(OUT, filed=True, available=True)),
        *_rows(MIN_PLAYERS - 1, 0, streak=2, word=OUT),
    ]
    coeffs = fit_words(rows, _coeffs())
    assert coeffs.cleared[:2] == (0.97, 0.9) and coeffs.quiet[:2] == (None, 0.6)
    assert coeffs.available[:2] == (None, 0.95)
    assert coeffs.carried == (None,) + (0.2,) * (PRE_DEBUT - 1)

    # A bench player's games are counted over his share of a regular's
    bench = _coeffs(role_minutes=(4.0, 20.0), role_shares=(0.5, 1.0))
    assert fit_words(_rows(100, 40, streak=1, minutes=4.0, word=replace(OUT, filed=True)), bench).cleared[1] == 0.8


def _nights(n: int, playing: int, **over) -> list[NextGames]:
    """`n` players alike with a second night a day after tomorrow's game, which the first `playing` of them play."""
    return [replace(r, played=(True, i < playing), second=(False, True), **({"age": 27.0} | over))
            for i, r in enumerate(_rows(n, n, games=2, minutes=over.pop("minutes", 30.0)))]


def test_a_second_nights_share_is_what_was_played_of_it_by_minutes_age_and_absence():
    # 0.9 on any night: a starter plays 0.81 of the second ones, a bench player all of them
    level = [*_nights(1000, 810), *_nights(1000, 990, minutes=10.0), *_nights(MIN_PLAYERS - 1, 0, minutes=16.0)]
    fitted, table = fit_second_nights(level, _coeffs())
    assert (fitted.second_minutes, fitted.second_shares) == ((10.0, 30.0), (1.1, 0.9))
    assert (fitted.second_age, fitted.second_out) == (0.0, 0.0) and [own for own, _error in table][0] == 4.0
    # ten years older sits one more in ten of them, and so does one who is out (his own curve gives him 0.5)
    fitted = fit_second_nights([*_nights(1000, 855, age=22.0), *_nights(1000, 765, age=32.0),
                                *_nights(1000, 400, streak=3)], _coeffs())[0]
    assert fitted.second_shares == (0.9,)
    assert (fitted.second_age, fitted.second_out) == pytest.approx((0.1, 0.1), abs=0.001)


def test_a_night_a_report_has_spoken_for_says_nothing_of_a_second_night():
    tonight = [replace(r, second=(True,)) for r in _rows(200, 0, word=FILED)]
    spoken = _coeffs(cleared=(0.98,) * PRE_DEBUT)
    assert fit_second_nights([*_nights(1000, 810), *tonight], spoken)[0].second_shares == (0.9,)
    # with no second night among the games there is nothing to fit
    assert fit_second_nights(_rows(200, 180, games=3), _coeffs()) == (_coeffs(), [])


def test_his_own_second_nights_count_by_how_well_they_tell_the_next_ones():
    resting = [*_nights(500, 0, nights=(6, 0)), *_nights(500, 500, nights=(6, 6))]
    alike = [*_nights(500, 450, nights=(6, 0)), *_nights(500, 450, nights=(6, 6))]
    assert fit_second_nights(resting, _coeffs())[0].second_own == 4.0
    assert fit_second_nights(alike, _coeffs())[0].second_own == 25.0


def test_the_error_is_measured_on_the_next_game_and_on_the_ones_after():
    first, after = errors(_rows(10, 9, games=3), _coeffs())
    assert (first.n, after.n) == (10, 20)
    assert first.record() == {"games": 10, "brier": 0.09, "said": 0.9, "played": 0.9}
    assert Error().record()["brier"] == 0.0


def test_a_fit_on_the_other_seasons_beats_the_curves_on_the_one_left_out():
    season = [
        *_rows(200, 90, minutes=4.0, games=4), *_rows(200, 180, games=4),
        *_rows(200, 20, streak=1, word=OUT, games=4), *_rows(200, 190, streak=1, word=replace(OUT, filed=True), games=4),
    ]
    by_season = {year: [replace(r, season=year) for r in season] for year in (2024, 2025, 2026)}
    record = combine([hold_out(by_season, year, _coeffs()) for year in by_season])
    for games in ("next_game", "games_after"):
        assert record[games]["fitted"]["brier"] < record[games]["curve"]["brier"]
        assert record[games]["fitted"]["games"] == record[games]["curve"]["games"]
    assert record["next_game"]["fitted"]["said"] == pytest.approx(record["next_game"]["fitted"]["played"], abs=0.002)


def test_the_regulars_second_nights_are_scored_with_the_share_and_as_any_other():
    by_season = {year: [replace(r, season=year) for r in _nights(300, 243)] for year in (2024, 2025, 2026)}
    record = combine([hold_out(by_season, year, _coeffs()) for year in by_season])["regulars_second_nights"]
    assert record["as_any_night"] == {"games": 900, "brier": 0.162, "said": 0.9, "played": 0.81}
    assert record["fitted"] == {"games": 900, "brier": 0.1539, "said": 0.81, "played": 0.81}


def test_a_fit_without_the_reports_carries_the_committed_numbers_over():
    fitted, tried = fit_chances([*_rows(100, 40, streak=1, word=OUT, games=3), *_nights(100, 80)], _coeffs())
    assert fitted.word_half_life in [half for half, _brier in tried["half_lives"]]
    assert fitted.second_own in [own for own, _error in tried["own_nights"]] and fitted.second_shares
    assert carried_over(_coeffs(version="t-1"), fitted) == replace(fitted, version="t-1")
    assert without(fitted) == _coeffs()


@pytest.mark.parametrize("seasons", [0, 1, 2])
def test_a_full_fit_with_too_few_reports_keeps_the_committed_chances(tmp_path, seasons):
    """No reports, one season of them, or two that never saw some of the words: with those the
    fitted file would not load."""
    from scripts.fit_live_projection import OUT, chances_or_committed

    for season in (2025, 2026)[:seasons]:
        opening = date(season, 10, 22)
        (tmp_path / f"reports_{season}.csv").write_text(HEADER + "".join(
            f"{opening + timedelta(days=n)},{opening + timedelta(days=n)},SAS,1,,\n" for n in range(0, 40, 2)))
    doc = json.loads(OUT.read_text())
    committed = Coefficients.from_json(doc)
    lines = {season: [replace(_line(pid, "SAS", 2 * i, 30), game_date=date(season, 10, 22) + timedelta(days=2 * i))
                      for i in range(20) for pid in range(1, 9)] for season in (2025, 2026)}
    fitted, record = chances_or_committed(
        doc, lines, [2025, 2026], {}, str(tmp_path) if seasons else None, _coeffs(version="t-1"), {}, None, 1)
    assert fitted == carried_over(_coeffs(version="t-1"), committed)
    assert fitted.role_shares and fitted.carried == committed.carried and record == doc["chance_fit"]


def test_a_morning_carries_his_age_his_second_nights_and_which_games_ahead_are_one():
    days = [n for i in range(6) for n in (3 * i, 3 * i + 1)]        # a back-to-back, a day off, and again
    lines = [_line(1, "SAS", n, 34) for n in days if n not in (4, 10)] + [_line(2, "SAS", n, 30) for n in days]
    rows = next_games(2026, [_day(12)], lines, {}, _filed(12), _coeffs(), {1: 22.9})
    assert [(r.nights, r.age, r.second) for r in rows] == [((4, 2), 22.9, (False, True) * 2), ((4, 4), None, (False, True) * 2)]


def test_two_fits_of_one_day_never_share_a_version(monkeypatch):
    from scripts import fit_live_projection as script

    class Today(date):
        @classmethod
        def today(cls):
            return cls(2026, 12, 23)

    monkeypatch.setattr(script, "date", Today)
    first = script.versioned("live-1+chances-2026-12-20+return-2026-12-23", "chances")
    assert first == "live-1+return-2026-12-23+chances-2026-12-23"
    second = script.versioned(first, "chances")
    assert second == "live-1+return-2026-12-23+chances-2026-12-23.2"
    assert script.versioned(second, "chances").endswith("+chances-2026-12-23.3")
