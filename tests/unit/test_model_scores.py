"""
`services.model_scores`: nights of sums added up into what the dashboard's
Model page shows, and what of it has lasted long enough to call out. The sums
are the pricing engine's (features, `engine/src/scorecard.rs`); every night
here is made up.
"""

from datetime import date, datetime, timedelta, timezone

import pytest

from services import model_scores as ms
from services.model_scores import Miss, Night, Odds, Score

pytestmark = pytest.mark.unit

START = date(2026, 11, 17)
NOW = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
BINS = (0.0, 0.1, 0.3, 0.5, 0.7, 0.8, 0.9, 0.97)


def _miss(n=0, said=0.0, had=0.0, off=0.0, squared=0.0) -> dict:
    return {"n": n, "said": said, "had": had, "off": off, "squared": squared}


def _odds(n=0, said=0.0, played=0, squared=0.0) -> dict:
    return {"n": n, "said": said, "played": played, "squared": squared}


def _sums(lines=100, lean=0.0, minutes_lean=0.0, sure=(100, 0.98, 98), typical=(12.0, 12.5)) -> dict:
    """A night of `lines` lines worth 20 points each, said `lean` too high, as the engine answers it;
    `sure` is (players, the chance said, how many played) in the bin from 97%."""
    points = _miss(lines, lines * (20 + lean), lines * 20.0, lines * 9.0, lines * typical[0] ** 2)
    minutes = _miss(lines, lines * (24 + minutes_lean), lines * 24.0, lines * 4.5, lines * 36.0)
    average = _miss(lines, lines * 19.5, lines * 20.0, lines * 8.9, lines * typical[1] ** 2)
    n, chance, played = sure
    odds = _odds(n, n * chance, played, n * 0.02)
    return {
        "points": points, "minutes": minutes, "points_at_his_minutes": points,
        "stats": {"pts": points, "reb": _miss()},
        "against_average": {"points": {"said": points, "average": average},
                            "minutes": {"said": minutes, "average": minutes}},
        "chance": odds,
        "chance_bins": [{"from": start, **(odds if start == 0.97 else _odds())} for start in BINS],
        "groups": [{"by": "minutes", "key": "30_up", "points": points, "minutes": minutes, "chance": odds},
                   {"by": "missed", "key": "5_up", "points": _miss(), "minutes": _miss(), "chance": _odds(10, 0.3, 0)},
                   {"by": "age", "key": "30_up", "points": _miss(), "minutes": _miss(), "chance": _odds()}],
    }


def _night(i: int, version="v1", **sums) -> Night:
    score = Score.of(_sums(**sums))
    return Night(START + timedelta(days=i), version, score.chance.n, score.points.n, score)


def _wobble(i: int) -> float:
    """What luck does to a night: three points one way, then the other."""
    return 3.0 if i % 2 else -3.0


# ---- nights added up ------------------------------------------------------------------


def test_a_lean_is_the_average_over_lines_not_over_nights():
    found = ms.lean_of([(100, 2100.0, 2000.0), (300, 6000.0, 6000.0)])
    assert (found.n, found.lean, found.said, found.had) == (400, 0.25, 20.25, 20.0)


def test_its_noise_is_how_much_whole_nights_differ():
    # ten nights of 100 lines, each three points off one way or the other: one night's three
    # points over the root of the nine others
    found = ms.lean_of([(100, 100 * (20 + _wobble(i)), 2000.0) for i in range(10)])
    assert found.lean == pytest.approx(0.0) and found.noise == pytest.approx(3.0 / 9 ** 0.5)
    assert not found.clear()
    # nights that all agree leave nothing to luck
    same = ms.lean_of([(100, 2100.0, 2000.0)] * 5)
    assert same.lean == 1.0 and same.noise == pytest.approx(0.0) and same.clear()
    level = ms.lean_of([(1, 30.0, 30.0), (1, 25.0, 25.0)])
    assert (level.lean, level.noise) == (0.0, 0.0) and not level.clear()


def test_one_night_has_no_noise_to_tell_a_lean_by():
    found = ms.lean_of([(100, 2300.0, 2000.0), (0, 0.0, 0.0)])
    assert found.lean == 3.0 and found.noise is None and not found.clear()
    assert ms.lean_of([(0, 0.0, 0.0)]) is None


def test_the_typical_miss_counts_big_ones_for_more():
    # both miss by five on average; the second does it with one big one
    assert ms.typical([Miss(2, 0, 0, 10.0, 50.0)]) == 5.0
    assert ms.typical([Miss(2, 0, 0, 10.0, 100.0)]) == pytest.approx(50 ** 0.5)


def test_a_window_is_days_not_nights():
    nights = [_night(i) for i in (0, 1, 5, 6)]
    assert [n.game_date for n in ms.window(nights, START + timedelta(days=6), 2)] == [
        START + timedelta(days=5), START + timedelta(days=6)]
    assert len(ms.window(nights, START + timedelta(days=5), None)) == 3


@pytest.mark.parametrize("broken", [
    {"points": {"n": 1, "said": 1.0, "had": 1.0, "off": 0.0}},                      # a sum short
    {"points": _miss(1.5)},
    {"points": _miss(True)},
    {"chance": _odds(1, float("nan"), 1)},
    {"minutes": _miss(1, None)},
    {"chance_bins": [_odds()]},
    {"groups": [{"by": "age"}]},
])
def test_sums_that_are_not_whole_are_not_read(broken):
    with pytest.raises((KeyError, TypeError, ValueError)):
        Score.of(_sums() | broken)


# ---- what has lasted ------------------------------------------------------------------


def _keys(found) -> list[str]:
    return [f.key for f in found]


def test_new_weights_are_the_parts_the_night_before_did_not_have():
    plain, more = _night(0, "live-1+status-3"), _night(1, "live-1+positions-2026-12-10+status-4")
    assert ms.new_weights(plain, more) == ["positions-2026-12-10"]
    assert ms.new_weights(more, plain) == []
    # the chances by status are refitted every morning: another number is another day
    assert ms.new_weights(plain, _night(1, "live-1+status-4")) is None
    assert ms.new_weights(None, plain) is None
    nights = [plain, more, _night(2, "live-1+positions-2026-12-10+status-5")]
    assert ms.since_new_weights(nights) == nights[1:]
    assert ms.since_new_weights(nights[1:]) == [] and ms.since_new_weights([]) == []


def test_a_finding_says_how_the_nights_on_newer_weights_did():
    nights = [_night(i, lean=1.5 + _wobble(i) / 6, sure=(100, 0.98, 92)) for i in range(20)]
    fixed = [_night(20 + i, "v2", lean=-0.2 + _wobble(i) / 6, sure=(100, 0.98, 97)) for i in range(3)]
    points, chance = ms.findings(nights + fixed)
    assert points.title == "Lines ran 1.3 points high"
    assert points.detail.endswith("Since the weights changed on Dec 7 (3 nights) they ran 0.4 low, give or take 0.3.")
    assert chance.detail.endswith("Since the weights changed on Dec 7 (3 nights) 97% did.")
    # one night has nothing to tell its luck by
    points, _chance = ms.findings(nights + fixed[:1])
    assert points.detail.endswith("Since the weights changed on Dec 7 (1 night) they ran 0.7 low.")


def test_a_model_that_is_right_on_average_has_nothing_to_look_at():
    assert ms.findings([_night(i, lean=_wobble(i)) for i in range(20)]) == []


def test_a_lean_that_lasts_is_called_out_and_a_few_nights_are_not():
    nights = [_night(i, lean=1.2 + 0.1 * _wobble(i)) for i in range(20)]
    found = ms.findings(nights)
    assert _keys(found) == ["points_high"]
    assert found[0].title == "Lines ran 1.2 points high"
    assert "2,000 lines over 20 nights said 21.2 and came to 20.0" in found[0].detail
    assert ms.findings(nights[:ms.FINDING_NIGHTS - 1]) == []
    assert _keys(ms.findings([_night(i, lean=-0.8) for i in range(12)])) == ["points_low"]


def test_a_lean_too_small_or_lost_in_the_noise_is_not():
    assert ms.findings([_night(i, lean=0.4) for i in range(20)]) == []
    assert ms.findings([_night(i, lean=1.0 + _wobble(i)) for i in range(20)]) == []     # noise 0.7


def test_minutes_have_their_own():
    assert _keys(ms.findings([_night(i, minutes_lean=-0.7) for i in range(12)])) == ["minutes_low"]


def test_a_chance_that_does_not_come_true_is():
    found = ms.findings([_night(i, sure=(100, 0.98, 92)) for i in range(12)])
    assert _keys(found) == ["chance"]
    assert found[0].title == "Players given a 98% chance to play played 92% of the time"
    assert "1,200 players said to be between 97% and 100%, over 12 nights." in found[0].detail
    # three points off is close enough, and so is a miss on a handful of players
    assert ms.findings([_night(i, sure=(100, 0.98, 95)) for i in range(12)]) == []
    assert ms.findings([_night(i, sure=(10, 0.98, 8)) for i in range(12)]) == []


def test_so_is_a_line_no_closer_than_the_season_average():
    found = ms.findings([_night(i, typical=(12.5, 12.4)) for i in range(12)])
    assert _keys(found) == ["average"]
    assert "typical miss was 12.50 points" in found[0].detail and "12.40" in found[0].detail


def test_only_the_last_four_weeks_count():
    nights = [_night(i, lean=2.0) for i in range(20)] + [_night(i) for i in range(20, 60)]
    assert ms.findings(nights) == []
    assert _keys(ms.findings(nights, nights[19].game_date)) == ["points_high"]


def test_a_finding_is_new_once():
    right = [_night(i) for i in range(28)]
    # two points high from here on: it takes a while to be more than luck
    nights = right + [_night(28 + i, lean=2.0) for i in range(20)]
    first = [i for i in range(29, len(nights) + 1) if ms.new_findings(nights[:i])]
    assert len(first) == 1 and _keys(ms.new_findings(nights[:first[0]])) == ["points_high"]
    # a season caught up on in one go has nothing new to say about what it always had
    assert ms.new_findings([_night(i, lean=2.0) for i in range(30)]) == []
    assert ms.new_findings([]) == []


# ---- the page -------------------------------------------------------------------------


def _card(nights, days=28, ahead=0):
    return ms.scorecard(nights, nights, "2026-27", days, ahead, NOW)


def test_the_page_before_the_first_night_is_scored():
    card = _card([])
    assert (card.available, card.season, card.points, card.by_night, card.findings) == (False, "2026-27", None, [], [])


def test_the_page_adds_up_its_window():
    nights = [_night(i, lean=1.0) for i in range(40)] + [_night(40, version="v2", lean=3.0)]
    card = _card(nights, days=7)
    assert (card.nights, card.since, card.until) == (7, START + timedelta(days=34), START + timedelta(days=40))
    assert (card.played, card.version) == (700, "v2")
    assert card.points.lean == pytest.approx(9 / 7) and card.points.miss == pytest.approx(9.0)
    assert [m.key for m in card.stats] == ["pts"]                       # nobody had a rebound line
    assert [(a.key, a.typical, round(a.average_typical, 6)) for a in card.against_average] == [
        ("points", 12.0, 12.5), ("minutes", 6.0, 6.0)]
    # the findings are read off four weeks, whatever the page shows
    assert card.finding_days == 28 and _keys(card.findings) == ["points_high"]
    assert _card(nights, days=None).nights == 41


def test_the_page_night_by_night():
    nights = [_night(i, lean=1.0) for i in range(3)] + [_night(3, version="v2", lean=5.0), _night(4, lines=0)]
    by_night = _card(nights, days=2).by_night
    assert [(n.game_date.day, n.version, n.lines) for n in by_night] == [(20, "v2", 100), (21, "v1", 0)]
    assert by_night[0].points_lean == pytest.approx(5.0)
    assert by_night[0].trailing_lean == pytest.approx(2.0)              # with the nights before the window
    assert (by_night[1].points_miss, by_night[1].points_lean) == (None, None)


def test_the_page_s_groups_and_chances():
    card = _card([_night(i) for i in range(3)])
    assert [(g.by, g.key, g.points.lines if g.points else None, g.chance.players) for g in card.groups] == [
        ("minutes", "30_up", 300, 300), ("missed", "5_up", None, 30)]   # nobody was 30 or over
    assert [(b.from_chance, b.to_chance, b.players) for b in card.chance_bins] == [(0.97, 1.0, 300)]
    assert card.chance.brier == pytest.approx(0.02) and card.chance.lean == pytest.approx(0.0)


def test_the_findings_are_tonight_s_whatever_mornings_are_shown():
    tonight = [_night(i, lean=2.0) for i in range(12)]
    card = ms.scorecard([], tonight, "2026-27", 28, 28, NOW)
    assert not card.available and _keys(card.findings) == ["points_high"]
