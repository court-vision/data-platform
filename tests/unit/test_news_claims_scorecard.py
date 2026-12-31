"""
How the news reader's answers are graded (services/pages/news_claims_scorecard.py and
`grade` in services/facts/transformers/news_claims.py): a status against who played,
the model against our own text reader, the report's lead, and the page's counts.
The reads are in tests/integration/test_news_claims_scorecard_reads.py.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Optional

import pytest

from services.facts.transformers.news_claims import STATES_MIN, STATUSES, Reading, claim_of, grade
from services.pages.news_claims_scorecard import (
    FLOORS,
    HEADLINE_CHARS,
    Stored,
    agreement,
    first_said,
    had_before_tip,
    score_reading,
    summarize,
    tally,
)

pytestmark = pytest.mark.unit

TIP = datetime(2026, 12, 5, 1, 30, tzinfo=timezone.utc)          # Friday Dec 4, 8:30 PM ET
FETCHED = datetime(2026, 12, 4, 0, 35, tzinfo=timezone.utc)      # the evening before


def reading(status: Optional[str] = "doubtful", *, states: Optional[float] = 0.97, chance: float = 0.9) -> Reading:
    if status is None:
        return Reading()
    rest = round((1 - chance) / 4, 4)
    return Reading(states_status=states, status=status, confidence=0.8,
                   probabilities={s: (chance if s == status else rest) for s in STATUSES})


def stored(status: Optional[str] = "doubtful", *, resolver: Optional[str] = None, states: Optional[float] = 0.97,
           chance: float = 0.9, source: str = "rotowire_rss", fetched: datetime = FETCHED, item: int = 1,
           headline: str = "Caleb Martin: Doubtful for Friday") -> Stored:
    return Stored(
        news_item_id=item, player_id=1628997, game_date=date(2026, 12, 4), game_id="0022600310",
        written_at=fetched - timedelta(minutes=3), read_at=fetched + timedelta(seconds=20), fetched_at=fetched,
        reading=reading(status, states=states, chance=chance), resolver=resolver, source=source, headline=headline,
        input_tokens=412, cost_usd=0.000017,
    )


def scored(row: Stored, played: Optional[bool], report=None):
    return score_reading(row, played=played, tip=TIP, report=report, name="Caleb Martin", team="DAL")


def card(rows: list[tuple[Stored, Optional[bool]]], **kwargs):
    calls = [scored(row, played) for row, played in rows]
    return summarize(calls, [(row.reading, played) for row, played in rows], **kwargs)


# ---- one status against the result ---------------------------------------------------------


@pytest.mark.parametrize("status, played, expected", [
    ("out", False, "right"), ("out", True, "wrong"),
    ("doubtful", False, "right"), ("doubtful", True, "wrong"),
    ("probable", True, "right"), ("probable", False, "wrong"),
    ("available", True, "right"), ("available", False, "wrong"),
    ("questionable", True, "open"), ("questionable", False, "open"),
    ("out", None, "pending"), ("questionable", None, "pending"),
    (None, True, None), (None, None, None),
])
def test_a_status_is_right_when_he_did_what_its_word_leans_toward(status, played, expected):
    assert grade(status, played) == expected


def test_a_claim_can_be_drawn_again_at_another_floor():
    unsure = reading("out", states=0.62)
    assert claim_of(unsure) is None and STATES_MIN > 0.62
    assert claim_of(unsure, states_min=0.6) == "out"
    assert claim_of(reading("out", chance=0.45), status_min=0.4) == "out"
    assert claim_of(Reading(), states_min=0.0, status_min=0.0) is None            # a refusal claims nothing


# ---- the model against our reader ----------------------------------------------------------


@pytest.mark.parametrize("claim, resolver, expected", [
    ("out", "out", "same"), ("out", "doubtful", "differ"),
    ("out", None, "jev_only"), (None, "out", "resolver_only"), (None, None, "neither"),
])
def test_the_two_readers_stand_one_of_five_ways(claim, resolver, expected):
    assert agreement(claim, resolver) == expected


def test_a_reading_carries_both_readers_statuses_and_their_grades():
    call = scored(stored("doubtful", resolver="questionable"), played=False)

    assert (call.claim, call.resolver, call.agreement) == ("doubtful", "questionable", "differ")
    assert (call.grade, call.resolver_grade, call.played) == ("right", "open", False)
    assert (call.status, call.states_status, call.chance) == ("doubtful", 0.97, 0.9)
    assert (call.name, call.team, call.tip) == ("Caleb Martin", "DAL", TIP)


def test_a_status_below_a_floor_is_shown_and_is_no_claim():
    call = scored(stored("out", states=0.4, resolver="out"), played=False)

    assert (call.status, call.claim, call.grade) == ("out", None, None)
    assert (call.agreement, call.resolver_grade) == ("resolver_only", "right")


def test_a_refused_reading_has_no_status_at_all():
    call = scored(stored(None), played=True)
    assert (call.status, call.chance, call.claim, call.agreement, call.grade) == (None, None, None, "neither", None)


def test_a_long_headline_is_cut():
    call = scored(stored(headline="word " * 200), played=None)
    assert len(call.headline) == HEADLINE_CHARS and call.headline.endswith("…")


# ---- the report's lead ---------------------------------------------------------------------


def test_the_lead_is_from_the_item_to_the_reports_first_row_with_the_same_word():
    report = [("questionable", FETCHED - timedelta(hours=3)), ("doubtful", FETCHED + timedelta(minutes=55)),
              ("out", FETCHED + timedelta(hours=20)), ("doubtful", FETCHED + timedelta(hours=21))]
    assert first_said(report, "doubtful") == FETCHED + timedelta(minutes=55)
    assert first_said(report, "probable") is None
    assert first_said(report, "out", before=FETCHED + timedelta(hours=20)) is None          # not ahead of the tip

    ahead = scored(stored("doubtful"), played=False, report=report)
    assert (ahead.report_at, ahead.lead_minutes) == (FETCHED + timedelta(minutes=55), 55.0)

    behind = scored(stored("questionable"), played=False, report=report)
    assert behind.lead_minutes == -180.0                                          # the news relayed the report


@pytest.mark.parametrize("row, report", [
    (stored("probable"), [("doubtful", FETCHED)]),                                # the report never said so
    (stored("doubtful"), None),                                                   # the report was not read that date
    (stored("doubtful", states=0.2), [("doubtful", FETCHED)]),                    # no claim
    (stored("doubtful", fetched=TIP + timedelta(hours=2)), [("doubtful", FETCHED)]),   # we had it after the tip
])
def test_no_lead_without_a_claim_we_had_in_time_and_a_report_that_said_the_same(row, report):
    call = scored(row, played=False, report=report)
    assert (call.report_at, call.lead_minutes) == (None, None)


def test_a_game_with_no_start_time_gets_no_lead_and_is_graded_all_the_same():
    # Nothing says the item, or the report's row, came ahead of a tip nobody knows.
    assert had_before_tip(FETCHED, TIP) and not had_before_tip(TIP, TIP)
    assert not had_before_tip(FETCHED, None)

    report = [("doubtful", FETCHED + timedelta(minutes=55))]
    call = score_reading(stored("doubtful"), played=False, tip=None, report=report, name="Caleb Martin")

    assert (call.report_at, call.lead_minutes, call.grade) == (None, None, "right")


# ---- the page's counts ---------------------------------------------------------------------


def test_a_tally_counts_each_grade_and_its_accuracy_leaves_the_open_and_pending_out():
    counted = tally(["right", "right", "wrong", "open", "pending", None, None])
    assert (counted.read, counted.right, counted.wrong, counted.open, counted.pending) == (5, 2, 1, 1, 1)
    assert counted.accuracy == pytest.approx(2 / 3)
    assert tally([None, "open", "pending"]).accuracy is None


def test_the_summary_counts_claims_and_grades_both_readers():
    s = card([
        (stored("out", resolver="out"), False),                  # same, both right
        (stored("doubtful", resolver="questionable"), True),     # differ: the model wrong, ours open
        (stored("available"), True),                             # the model only, right
        (stored("out", states=0.3, resolver="out"), True),       # ours only, wrong
        (stored("questionable", states=0.1), False),             # neither
        (stored(None), None),                                    # refused
        (stored("probable", resolver="probable"), None),         # same, pending
    ], input_tokens=2884, cost_usd=0.000119, month_spent_usd=0.0013, month_cap_usd=2.0)

    assert (s.readings, s.claims, s.no_claim, s.refused) == (7, 4, 2, 1)
    assert (s.jev.read, s.jev.right, s.jev.wrong, s.jev.pending, s.jev.accuracy) == (4, 2, 1, 1, pytest.approx(2 / 3))
    assert (s.resolver.read, s.resolver.right, s.resolver.wrong, s.resolver.open, s.resolver.pending) == (4, 1, 1, 1, 1)
    assert [(row.agreement, row.readings) for row in s.agreements] == [
        ("same", 2), ("differ", 1), ("jev_only", 1), ("resolver_only", 1), ("neither", 2),
    ]
    by = {row.agreement: row for row in s.agreements}
    assert (by["jev_only"].jev.right, by["jev_only"].resolver.read) == (1, 0)
    assert (by["differ"].jev.wrong, by["differ"].resolver.open) == (1, 1)
    assert (by["resolver_only"].jev.read, by["resolver_only"].resolver.wrong) == (0, 1)
    assert (s.input_tokens, s.cost_usd, s.month_spent_usd, s.month_cap_usd) == (2884, 0.000119, 0.0013, 2.0)


def test_each_word_says_how_often_its_players_played():
    s = card([
        (stored("questionable"), True), (stored("questionable"), True), (stored("questionable"), False),
        (stored("questionable"), None),
        (stored("out"), False),
        (stored("probable", states=0.2), True),                  # no claim: counted under no word
    ])

    words = {word.status: word for word in s.words}
    assert [word.status for word in s.words] == list(STATUSES)
    q = words["questionable"]
    assert (q.claims, q.graded, q.played, q.play_share) == (4, 3, 2, pytest.approx(2 / 3))
    assert (words["out"].claims, words["out"].played, words["out"].play_share) == (1, 0, 0.0)
    assert (words["probable"].claims, words["probable"].play_share) == (0, None)


def test_sources_are_listed_by_how_much_they_were_read():
    s = card([
        (stored("out", source="espn_injuries", resolver="out"), False),
        (stored("out", source="espn_injuries"), True),
        (stored("available", source="rotowire_rss"), True),
    ])

    assert [(row.source, row.readings, row.jev.right, row.jev.wrong) for row in s.sources] == [
        ("espn_injuries", 2, 1, 1), ("rotowire_rss", 1, 1, 0),
    ]
    assert s.sources[0].resolver.right == 1


def test_the_floors_say_what_other_cutoffs_would_have_claimed():
    s = card([
        (stored("out", states=0.95), False),
        (stored("out", states=0.75), False),
        (stored("available", states=0.65), False),               # a claim only from 0.6 down, and wrong
        (stored("out", states=0.55), None),                      # pending: a claim, in no accuracy
        (stored("out", states=0.95, chance=0.3), True),          # its status is not clear at any floor
    ])

    assert [row.states_min for row in s.floors] == list(FLOORS)
    assert [(row.states_min, row.current) for row in s.floors if row.current] == [(STATES_MIN, True)]
    at = {row.states_min: (row.claims, row.right, row.wrong, row.accuracy) for row in s.floors}
    assert at[0.5] == (4, 2, 1, pytest.approx(2 / 3))
    assert at[0.6] == (3, 2, 1, pytest.approx(2 / 3))
    assert at[0.7] == (2, 2, 0, 1.0)
    assert at[0.9] == (1, 1, 0, 1.0)
    assert s.claims == at[STATES_MIN][0]


def test_the_lead_counts_who_said_it_first_over_the_claims_the_report_matched():
    said = [("doubtful", FETCHED + timedelta(minutes=40))]
    rows = [stored("doubtful", item=1), stored("doubtful", fetched=FETCHED + timedelta(hours=1), item=2),
            stored("out", item=3)]
    calls = [scored(row, False, report=said) for row in rows]

    s = summarize(calls, [(row.reading, False) for row in rows], report_covered=3)

    assert (s.report_covered, s.report_matched, s.news_first, s.report_first) == (3, 2, 1, 1)
    assert s.median_lead_minutes == 10.0                                          # of +40 and -20


def test_a_lead_of_seconds_keeps_its_side():
    # Rounded to a tenth of a minute both would read 0.0, and count for the report.
    said = [("doubtful", FETCHED + timedelta(seconds=2))]
    rows = [stored("doubtful", item=1), stored("doubtful", fetched=FETCHED + timedelta(seconds=4), item=2)]
    calls = [scored(row, False, report=said) for row in rows]

    s = summarize(calls, [(row.reading, False) for row in rows], report_covered=2)

    assert [call.lead_minutes for call in calls] == [pytest.approx(2 / 60), pytest.approx(-2 / 60)]
    assert (s.report_matched, s.news_first, s.report_first, s.median_lead_minutes) == (2, 1, 1, 0.0)


def test_an_empty_summary_has_every_row_and_no_rates():
    s = summarize([], [])

    assert (s.readings, s.claims, s.jev.accuracy, s.median_lead_minutes) == (0, 0, None, None)
    assert len(s.agreements) == 5 and len(s.words) == 5 and len(s.floors) == len(FLOORS) and s.sources == []
    # Whether the claims move verdicts is the caller's to say (NEWS_CLAIMS_LIVE): the grading is the same.
    assert not s.live and summarize([], [], live=True).live
