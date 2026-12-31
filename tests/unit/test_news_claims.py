"""
The news-claims reader's rules (services/facts/transformers/news_claims.py): which game
a note is read against, the content and questions a request carries, how an answer
is read, and what counts as a claim.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from services.facts.transformers.availability import ET
from services.facts.transformers.news_claims import (
    QUESTIONS,
    STATES_MIN,
    STATUSES,
    STATUS_MIN,
    Reading,
    TeamGame,
    claim_confidence,
    claim_of,
    item_text,
    next_game,
    read_answers,
    resolver_reading,
    state_for,
    still_ahead,
    team_name,
)

pytestmark = pytest.mark.unit

FRIDAY = TeamGame("0022600310", date(2026, 12, 4), "SAS", True, datetime(2026, 12, 4, 20, 30, tzinfo=ET))
SUNDAY = TeamGame("0022600340", date(2026, 12, 6), "HOU", False, datetime(2026, 12, 6, 19, 0, tzinfo=ET))


def et(day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, day, hour, minute, tzinfo=ET).astimezone(timezone.utc)


# ---- the game a note is about --------------------------------------------------------------


def test_a_note_is_read_against_the_first_game_still_ahead_when_it_was_written():
    assert next_game([FRIDAY, SUNDAY], et(3, 19, 32)) == FRIDAY
    assert next_game([SUNDAY, FRIDAY], et(4, 20, 29)) == FRIDAY       # a minute before the tip
    assert next_game([FRIDAY, SUNDAY], et(4, 20, 30)) == SUNDAY       # from the tip on, the game after
    assert next_game([FRIDAY, SUNDAY], et(6, 19, 0)) is None
    assert next_game([], et(3, 12)) is None


def test_a_game_with_no_start_time_is_ahead_through_its_own_date():
    untimed = TeamGame("0022600311", date(2026, 12, 4), "SAS", True)
    assert next_game([untimed, SUNDAY], et(4, 23, 30)) == untimed
    assert next_game([untimed, SUNDAY], et(5, 0, 30)) == SUNDAY


def test_a_game_is_still_ahead_until_its_tip():
    # What a claim is written to the report log by: one about a game that has tipped is past moving.
    assert still_ahead(FRIDAY, et(4, 20, 29)) and not still_ahead(FRIDAY, et(4, 20, 30))
    untimed = TeamGame("0022600311", date(2026, 12, 4), "SAS", True)
    assert still_ahead(untimed, et(4, 23, 59)) and not still_ahead(untimed, et(5, 0, 0))


# ---- what is sent --------------------------------------------------------------------------


def test_the_state_names_the_player_his_next_game_and_when_the_note_was_written():
    state = state_for(
        player="Caleb Martin", team="DAL", game=FRIDAY, written_at=et(3, 19, 32),
        headline="Caleb Martin: Doubtful for Friday",
        body="Martin (ankle) is doubtful for Friday's game against the Spurs.",
    )
    assert state == {
        "player": "Caleb Martin",
        "team": "Dallas Mavericks",
        "next_game": "Friday, December 4, 2026 at 8:30 PM ET, at home against the San Antonio Spurs",
        "written": "Thursday, December 3, 2026 at 7:32 PM ET",
        "text": "Caleb Martin: Doubtful for Friday\nMartin (ankle) is doubtful for Friday's game against the Spurs.",
    }
    away = state_for(player="Caleb Martin", team="DAL", game=SUNDAY, written_at=et(5, 9), headline="x", body=None)
    assert away["next_game"] == "Sunday, December 6, 2026 at 7:00 PM ET, away at the Houston Rockets"
    untimed = TeamGame("0022600311", date(2026, 12, 4), "SAS", True)
    assert state_for(player="A", team="DAL", game=untimed, written_at=et(3, 9), headline="x", body=None)[
        "next_game"] == "Friday, December 4, 2026, at home against the San Antonio Spurs"


def test_an_item_whose_blurb_repeats_its_headline_is_sent_once_and_a_long_one_is_cut():
    note = "Martin (ankle) is doubtful for Friday's game against the Spurs."
    assert item_text(note, note) == note
    assert item_text(note, None) == note
    assert item_text(None, note) == note
    long = item_text("Headline", "word " * 2000)
    assert long.startswith("Headline\nword word") and long.endswith("…") and len(long) < 2100
    assert team_name("XYZ") == "XYZ" and team_name(None) == ""


def test_the_questions_are_one_yes_or_no_and_one_choice_among_the_five_statuses():
    assert set(QUESTIONS) == {"states_status", "status"}
    assert QUESTIONS["states_status"]["type"] == "noul"
    assert set(QUESTIONS["states_status"]["criteria"]) == {"true", "false"}
    assert QUESTIONS["status"]["type"] == "choice"
    assert tuple(QUESTIONS["status"]["criteria"]) == STATUSES
    # Every question points at the state's fields by name, as the model's guide asks.
    for question in QUESTIONS.values():
        assert "`player`" in question["instructions"] and "`next_game`" in question["instructions"]


# ---- reading an answer ---------------------------------------------------------------------

DOUBTFUL = {
    "states_status": {"type": "noul", "noul": 0.97},
    "status": {"type": "choice", "choice": "doubtful", "confidence": 0.84,
               "probabilities": {"out": 0.08, "doubtful": 0.87, "questionable": 0.05, "probable": 0, "available": 0}},
}


def test_an_answer_is_read_as_given():
    reading = read_answers(DOUBTFUL)
    assert reading == Reading(states_status=0.97, status="doubtful", confidence=0.84, probabilities={
        "out": 0.08, "doubtful": 0.87, "questionable": 0.05, "probable": 0.0, "available": 0.0})
    assert reading.answered and claim_of(reading) == "doubtful"


@pytest.mark.parametrize("answers", [
    None,
    {},
    "nonsense",
    {"states_status": {"type": "refusal"}, "status": {"type": "refusal"}},
    {"states_status": {"type": "noul", "noul": "high"}, "status": {"type": "choice", "choice": "day_to_day"}},
    {"states_status": {"type": "noul", "noul": 1.4}, "status": {"type": "score", "score": 2}},
    {"states_status": {"type": "noul", "noul": True}, "status": ["out"]},
])
def test_a_refusal_or_a_shape_it_does_not_know_reads_as_no_answer(answers):
    reading = read_answers(answers)
    assert reading == Reading() and not reading.answered and claim_of(reading) is None


def test_half_an_answer_keeps_the_half_and_is_no_claim():
    yes_only = read_answers({"states_status": {"type": "noul", "noul": 0.9}, "status": {"type": "refusal"}})
    assert yes_only == Reading(states_status=0.9) and claim_of(yes_only) is None
    choice_only = read_answers({"status": {"type": "choice", "choice": "out", "probabilities": {"out": 1}}})
    assert (choice_only.states_status, choice_only.status) == (None, "out") and claim_of(choice_only) is None


def test_a_choice_keeps_only_the_five_statuses_probabilities():
    reading = read_answers({
        "states_status": {"type": "noul", "noul": 0.8},
        "status": {"type": "choice", "choice": "out", "confidence": "n/a",
                   "probabilities": {"out": 0.9, "other": 0.1, "doubtful": "low", "probable": -1}},
    })
    assert reading.probabilities == {"out": 0.9} and reading.confidence is None
    assert claim_of(reading) == "out"


def test_a_claim_needs_the_text_to_give_a_status_and_the_status_to_be_clear():
    def reading(states, chance):
        return Reading(states_status=states, status="out", probabilities={"out": chance, "doubtful": 1 - chance})

    assert claim_of(reading(STATES_MIN, STATUS_MIN)) == "out"
    assert claim_of(reading(STATES_MIN - 0.01, 0.99)) is None       # a recap that happens to say "out"
    assert claim_of(reading(0.99, STATUS_MIN - 0.01)) is None       # a status, but which is a coin toss
    assert claim_of(Reading(states_status=0.99, status="out")) is None    # no probabilities to go by


def test_a_claims_confidence_in_the_log_follows_the_less_sure_of_the_two_answers():
    def reading(states, chance, status="out"):
        return Reading(states_status=states, status=status, probabilities={status: chance})

    assert claim_confidence(reading(1.0, 1.0)) == 60
    assert claim_confidence(reading(0.97, 0.88)) == 58              # 40 + 20 x 0.88
    assert claim_confidence(reading(STATES_MIN, 0.99)) == 54
    assert claim_confidence(reading(0.99, STATUS_MIN)) == 50
    # Always under the feeds that state a status outright (ESPN fantasy's 70 is the lowest).
    assert claim_confidence(Reading(states_status=0.99, status="out")) == 40
    assert claim_confidence(Reading()) == 40


# ---- the resolver's own reading of the same text -------------------------------------------


def test_the_resolvers_reader_is_run_on_the_same_text_for_the_same_game():
    written = et(3, 19, 32)
    assert resolver_reading("rotowire_rss", "Caleb Martin: Doubtful for Friday",
                            "Martin (ankle) is doubtful for Friday's game against the Spurs.",
                            written, FRIDAY) == "doubtful"
    assert resolver_reading("rotowire_rss", "Caleb Martin: Won't play Friday",
                            "Martin (ankle) has been ruled out for Friday's game against San Antonio.",
                            written, FRIDAY) == "out"
    # A status for another game is none for this one, and a note that names none reads as none.
    assert resolver_reading("rotowire_rss", "Caleb Martin: Questionable for Sunday",
                            "Martin (ankle) is questionable for Sunday's game against Houston.",
                            written, FRIDAY) is None
    assert resolver_reading("realgm_rss", "Caleb Martin Dealing With Ankle Soreness", None, written, FRIDAY) is None


def test_of_a_note_on_espns_list_the_resolver_reads_the_short_note_alone():
    short = "Martin (ankle) is dealing with soreness."
    long = "The Mavericks list him as questionable for Friday's game against the Spurs."
    assert resolver_reading("espn_injuries", short, long, et(3, 19, 32), FRIDAY) is None
    assert resolver_reading("espn_player_news", short, long, et(3, 19, 32), FRIDAY) == "questionable"


WEMBY, CASTLE, FOX, HARPER, VASSELL = 1641705, 1642264, 1628368, 1642263, 1630170


def test_the_reader_is_started_for_the_items_it_reads():
    """`reads`, which the news source's look asks of each new item, follows UNREAD_SQL's rule at that
    time: a kind that says whether a player plays, one to MAX_PLAYERS players, one of them on a team."""
    from pipelines.news_claims import MAX_PLAYERS, reads

    teams = {WEMBY: "SAS", CASTLE: "SAS", FOX: "SAS", HARPER: "SAS"}
    assert reads("injury", [WEMBY], teams)
    assert reads("lineup", [VASSELL, WEMBY], teams)            # one of them on a team is enough
    assert not reads("performance", [WEMBY], teams)            # a box score recap says nothing of the next game
    assert not reads("transaction", [WEMBY], teams)            # Dime's kind, not the reader's
    assert not reads("availability", [VASSELL], teams)         # no team: no game to ask about
    assert not reads("injury", [], teams)
    five = [WEMBY, CASTLE, FOX, HARPER, VASSELL]
    assert MAX_PLAYERS == 4 and not reads("injury", five, teams)   # a roundup
    assert reads("injury", [WEMBY, WEMBY, CASTLE, FOX, HARPER], teams)   # a player linked twice is one
