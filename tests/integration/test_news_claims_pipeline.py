"""
The news-claims reader against Postgres (pipelines/news_claims.py): which stored items
it asks about and against which game, what it stores of each answer, what a second run
leaves alone, how a failed request and the month's cap stop it, how long the trigger holds
off after the provider refuses the account, and which answers it writes to the report log
as claims, where they move a verdict (what the NBA's report then does about a claim is
tests/integration/test_availability_writes.py).

Jev is faked (`FakeJev` answers from a script, by player); everything under it runs for
real under freeze_time. The night is Thursday Dec 3, 2026, 7:40 PM ET: Dallas hosts San
Antonio on Friday and plays at Houston on Sunday; Denver hosts Utah on Friday.
"""

from __future__ import annotations

from datetime import date, datetime, time, timezone
from typing import Optional

import pytest
from freezegun import freeze_time
from pydantic import SecretStr

from core.settings import settings
from db.base import db
from cv_core.db.models.nba.availability import AvailabilityReport, PlayerAvailability
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.news import NewsItem, NewsItemPlayer
from cv_core.db.models.nba.news_claims import NewsClaim
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from pipelines import availability, news_claims
from pipelines.news_claims import UNKNOWN_COST_USD, NewsClaimsPipeline, idle_reason, month_spend, unread
from pipelines.transformers.news_claims import QUESTIONS, STATUSES
from schemas.common import ApiStatus
from services.jev_client import Decision

pytestmark = pytest.mark.integration

MARTIN, JOKIC, DONCIC, FREE_AGENT = 1628997, 203999, 1629029, 1630000
PLAYERS = {
    MARTIN: ("Caleb Martin", "DAL"),
    JOKIC: ("Nikola Jokić", "DEN"),
    DONCIC: ("Luka Dončić", "LAL"),          # the Lakers have no game in the next eight days here
    FREE_AGENT: ("Free Agent", None),
}
DAL_SAS, DAL_HOU, DEN_UTA = "0022600310", "0022600340", "0022600311"
FRIDAY, SUNDAY = date(2026, 12, 4), date(2026, 12, 6)
NOW = "2026-12-04T00:40:00"                  # Thursday 7:40 PM ET
FRIDAY_5PM = "2026-12-04T22:00:00"           # the day of Dallas's and Denver's games, before both tips
MODEL = "typesafe/jev-1.14-20261014"
COST = 0.000017304


def _utc(at: str) -> datetime:
    return datetime.fromisoformat(at).replace(tzinfo=timezone.utc)


def answered(status: str, *, states: float = 0.97, chance: float = 0.9, cost: float = COST) -> Decision:
    rest = round((1 - chance) / 4, 4)
    probabilities = {s: (chance if s == status else rest) for s in STATUSES}
    return Decision(ok=True, model=MODEL, input_tokens=412, cost_usd=cost, status_code=200, answers={
        "states_status": {"type": "noul", "noul": states},
        "status": {"type": "choice", "choice": status, "confidence": 0.84, "probabilities": probabilities},
    })


REFUSED = Decision(ok=True, model=MODEL, input_tokens=380, cost_usd=COST, status_code=200,
                   answers={"states_status": {"type": "refusal"}, "status": {"type": "refusal"}})


class FakeJev:
    enabled = True
    model = "typesafe/jev-1.14"

    def __init__(self):
        self.states: list[dict] = []
        self.questions: list[dict] = []
        self.script: dict[str, Decision] = {}

    def decide(self, state, questions):
        self.states.append(state)
        self.questions.append(questions)
        return self.script.get(state["player"], answered("questionable", states=0.05))

    @property
    def asked(self) -> list[str]:
        return [state["player"] for state in self.states]


def item(headline: str, body: str = None, *, players=(MARTIN,), kind="availability", source="rotowire_rss",
         published: str = "2026-12-04T00:32:00", fetched: str = "2026-12-04T00:35:00") -> NewsItem:
    news = NewsItem.create(
        source=source, source_item_id=f"{source}-{headline[:40]}-{published}", headline=headline, body=body,
        kind=kind, published_at=_utc(published) if published else None, fetched_at=_utc(fetched),
    )
    for pid in players:
        NewsItemPlayer.create(news_item=news, player=pid, linked_by="name")
    return news


def doubtful_note(**kwargs) -> NewsItem:
    return item("Caleb Martin: Doubtful for Friday",
                "Martin (ankle) is doubtful for Friday's game against the Spurs.", **kwargs)


def ruled_out_note(**kwargs) -> NewsItem:
    """Friday afternoon: Martin will not play that night."""
    kwargs = {"published": "2026-12-04T21:50:00", "fetched": "2026-12-04T21:55:00", **kwargs}
    return item("Caleb Martin: Ruled out Friday",
                "Martin (ankle) has been ruled out for Friday's game against the Spurs.", **kwargs)


@pytest.fixture
def night(integration_db, emit_event, monkeypatch):
    for pid, (name, team) in PLAYERS.items():
        Player.create(id=pid, name=name, name_normalized=name.lower().strip())
        if team:
            PlayerProfile.create(player=pid, team=team, to_year=None)
    for game_id, day, home, away, tip in (
        (DAL_SAS, date(2026, 12, 4), "DAL", "SAS", time(20, 30)),
        (DAL_HOU, date(2026, 12, 6), "HOU", "DAL", time(19, 0)),
        (DEN_UTA, date(2026, 12, 4), "DEN", "UTA", time(21, 0)),
    ):
        Game.create(game_id=game_id, game_date=day, season="2026-27", home_team=home, away_team=away, start_time_et=tip)
    monkeypatch.setattr(settings, "openrouter_api_key", SecretStr("sk-or-test"))
    monkeypatch.setattr(settings, "news_claims_enabled", True)
    monkeypatch.setattr(settings, "news_claims_max_per_run", 40)
    monkeypatch.setattr(settings, "news_claims_lookback_hours", 12)
    monkeypatch.setattr(settings, "news_claims_monthly_cap_usd", 2.0)
    monkeypatch.setattr(settings, "news_claims_live", True)
    monkeypatch.setattr(news_claims, "_hold", news_claims._Hold())               # none left by another test
    return Reader()


class Reader:
    def __init__(self):
        self.jev = FakeJev()
        (self._events_before,), = db.execute_sql("SELECT COALESCE(max(id), 0) FROM ops.events").fetchall()

    def scratches(self) -> list[dict]:
        """The verdict.reaction events recorded since the night began: what the late-scratch swap hears."""
        return [keys for (keys,) in db.execute_sql(
            "SELECT keys FROM ops.events WHERE kind = 'verdict.reaction' AND id > %s ORDER BY id",
            (self._events_before,),
        ).fetchall()]

    def run(self, at: str = NOW):
        pipeline = NewsClaimsPipeline()
        pipeline.client = self.jev
        seen = []
        pipeline.after_execute = seen.append
        with freeze_time(at):
            result = pipeline._run_sync()
        assert result.status == ApiStatus.SUCCESS, result.error
        return result, dict(seen[0].skip_reasons), dict(seen[0].failure_reasons)


def claims() -> list[NewsClaim]:
    return list(NewsClaim.select().order_by(NewsClaim.id))


def logged() -> list[AvailabilityReport]:
    """The report log (nba.availability_reports), in the order written."""
    return list(AvailabilityReport.select().order_by(AvailabilityReport.id))


def verdict(pid: int, day: date) -> Optional[PlayerAvailability]:
    return PlayerAvailability.get_or_none((PlayerAvailability.player == pid) & (PlayerAvailability.game_date == day))


def aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def test_a_run_asks_about_each_unread_item_once_and_stores_the_answer_as_given(night):
    note = doubtful_note()
    night.jev.script["Caleb Martin"] = answered("doubtful", states=0.97, chance=0.88)

    result, skips, failures = night.run()

    assert (result.records_processed, skips, failures) == (1, {}, {})
    assert night.jev.questions == [QUESTIONS]
    assert night.jev.states == [{
        "player": "Caleb Martin",
        "team": "Dallas Mavericks",
        "next_game": "Friday, December 4, 2026 at 8:30 PM ET, at home against the San Antonio Spurs",
        "written": "Thursday, December 3, 2026 at 7:32 PM ET",
        "text": "Caleb Martin: Doubtful for Friday\nMartin (ankle) is doubtful for Friday's game against the Spurs.",
    }]
    (row,) = claims()
    assert (row.news_item_id, row.player_id) == (note.id, MARTIN)
    assert (row.game_date, row.game_id) == (date(2026, 12, 4), DAL_SAS)
    assert row.claimed_at.replace(tzinfo=timezone.utc) == _utc("2026-12-04T00:32:00")
    assert (row.states_status, row.status, row.confidence) == (0.97, "doubtful", 0.84)
    assert row.probabilities == {
        "out": 0.03, "doubtful": 0.88, "questionable": 0.03, "probable": 0.03, "available": 0.03}
    assert row.blurb_status == "doubtful"            # the resolver's own reader, on the same text
    assert (row.model, row.input_tokens, row.cost_usd) == (MODEL, 412, COST)
    assert row.pipeline_run_id is not None

    # The row is the record that the item was read: the next run asks nothing.
    again, _, _ = night.run("2026-12-04T00:45:00")
    assert again.records_processed == 0 and len(night.jev.states) == 1 and len(claims()) == 1


# ---- the claims it writes to the report log ----------------------------------------------------


def test_a_claim_about_a_game_ahead_is_written_to_the_report_log_and_moves_his_verdict(night):
    note = doubtful_note()
    night.jev.script["Caleb Martin"] = answered("doubtful", states=0.97, chance=0.88)

    _, skips, failures = night.run()

    (row,) = logged()
    assert (row.player_id, row.game_date, row.game_id) == (MARTIN, FRIDAY, DAL_SAS)
    assert (row.source, row.status, row.detail) == ("news_claim", "doubtful", "Caleb Martin: Doubtful for Friday")
    # Timed by when the note was written, which is what the resolver weighs it by.
    assert aware(row.source_time) == _utc("2026-12-04T00:32:00") and aware(row.observed_at) == _utc(NOW)
    assert (row.confidence, row.news_item_id) == (58, note.id) and row.pipeline_run_id is not None
    friday = verdict(MARTIN, FRIDAY)
    assert (friday.verdict, friday.decided_by, friday.game_id, friday.final, friday.confidence) == (
        "doubtful", "news_claim", DAL_SAS, False, 58)
    assert friday.detail == "Caleb Martin: Doubtful for Friday"
    # It is Thursday: Friday's verdict is written ahead, as the report's are, and is a late
    # scratch to Friday's first availability run, not now.
    assert night.scratches() == [] and (skips, failures) == ({}, {})

    night.run("2026-12-04T00:45:00")                                 # nothing is written twice
    assert len(logged()) == 1 and len(claims()) == 1


def test_a_claim_about_tonights_game_is_recorded_as_a_late_scratch(night):
    ruled_out_note()
    item("Nikola Jokic: Questionable Friday", "Jokic (wrist) is questionable for Friday's game against Utah.",
         players=(JOKIC,), published="2026-12-04T21:51:00", fetched="2026-12-04T21:55:00")
    night.jev.script["Caleb Martin"] = answered("out")
    night.jev.script["Nikola Jokić"] = answered("questionable")

    _, _, failures = night.run(FRIDAY_5PM)

    martin, jokic = verdict(MARTIN, FRIDAY), verdict(JOKIC, FRIDAY)
    assert (martin.verdict, martin.decided_by, jokic.verdict) == ("out", "news_claim", "questionable")
    assert aware(martin.changed_at) == _utc(FRIDAY_5PM)
    (event,) = night.scratches()                                     # one event a run, as the availability job's
    assert (event["players"], event["dates"]) == ([MARTIN], ["2026-12-04"])       # questionable is no scratch
    (change,) = event["changes"]
    assert (change["player_id"], change["verdict"], change["previous_verdict"], change["source"]) == (
        MARTIN, "out", None, "news_claim")
    assert failures == {}

    night.run("2026-12-04T22:05:00")
    assert len(night.scratches()) == 1 and len(logged()) == 2


def test_a_second_note_is_written_too_and_the_one_written_last_decides(night):
    doubtful_note()                                                   # 7:32 PM
    item("Caleb Martin: Won't play Friday", "Martin (ankle) has been ruled out for Friday against the Spurs.",
         source="espn_player_news", published="2026-12-04T00:36:00", fetched="2026-12-04T00:38:00")
    item("Caleb Martin: Listed as doubtful", "Martin (ankle) is doubtful for Friday.",
         source="realgm_rss", published="2026-12-04T00:30:00", fetched="2026-12-04T00:39:00")
    answers = iter([answered("doubtful"), answered("out"), answered("doubtful")])       # newest fetched first
    night.jev.decide = lambda state, questions: next(answers)

    night.run()

    # Each note is a row of its own, the same word or not, in the order they were written.
    assert [(r.status, aware(r.source_time).strftime("%H:%M")) for r in logged()] == [
        ("doubtful", "00:30"), ("doubtful", "00:32"), ("out", "00:36")]
    friday = verdict(MARTIN, FRIDAY)
    assert (friday.verdict, friday.detail) == ("out", "Caleb Martin: Won't play Friday")


def test_an_answer_under_either_floor_and_a_refusal_are_stored_and_move_nothing(night):
    doubtful_note()
    item("Nikola Jokic: Dealing with wrist soreness", players=(JOKIC,), kind="injury")
    item("Nikola Jokic: Status unclear for Friday", players=(JOKIC,), fetched="2026-12-04T00:36:00")
    night.jev.script["Caleb Martin"] = answered("out", states=0.69)               # a status? not sure enough
    answers = iter([answered("out", chance=0.49), REFUSED])                       # which status? a coin toss
    night.jev.decide = lambda state, questions: (
        night.jev.script["Caleb Martin"] if state["player"] == "Caleb Martin" else next(answers))

    night.run()

    assert len(claims()) == 3 and logged() == [] and PlayerAvailability.select().count() == 0
    with freeze_time(NOW):
        assert idle_reason() == "nothing_unread"                                  # and nothing waits to be written


def test_a_claim_read_after_its_game_tipped_is_not_written(night):
    # Written ten minutes before Friday's tip, fetched and read five minutes after it: the
    # reading is stored against Friday's game, which the box score now speaks for.
    doubtful_note(published="2026-12-05T01:20:00", fetched="2026-12-05T01:34:00")
    night.jev.script["Caleb Martin"] = answered("out")

    night.run("2026-12-05T01:35:00")

    (reading,) = claims()
    assert (reading.game_id, reading.status) == (DAL_SAS, "out")
    assert logged() == [] and verdict(MARTIN, FRIDAY) is None


def test_in_shadow_nothing_is_written_and_going_live_writes_what_is_still_ahead(night, monkeypatch):
    """NEWS_CLAIMS_LIVE=false is the four days before 2026-12-11: answers stored, no verdict
    moved. Switched on, the first run writes the stored claims about games still to be played,
    each timed by its note, and leaves the rest."""
    monkeypatch.setattr(settings, "news_claims_live", False)
    doubtful_note()                                                   # Dallas, Friday
    item("Nikola Jokic: Out Friday", "Jokic (wrist) will not play Friday against Utah.", players=(JOKIC,))
    night.jev.script["Caleb Martin"] = answered("doubtful")
    night.jev.script["Nikola Jokić"] = answered("out")

    night.run()

    assert len(claims()) == 2 and logged() == [] and PlayerAvailability.select().count() == 0
    with freeze_time(NOW):
        assert idle_reason() == "nothing_unread"
    # Before it goes live Jokić is traded to the Lakers: Friday's Denver game is not his any more.
    PlayerProfile.update(team="LAL").where(PlayerProfile.player == JOKIC).execute()

    monkeypatch.setattr(settings, "news_claims_live", True)
    with freeze_time("2026-12-04T15:00:00"):
        assert idle_reason() is None                                  # nothing to ask, a claim to write
    result, skips, failures = night.run("2026-12-04T15:00:00")        # Friday 10 AM ET: the game's own day

    assert (result.records_processed, skips, failures, len(night.jev.states)) == (0, {}, {}, 2)
    (row,) = logged()
    assert (row.player_id, row.status, aware(row.source_time)) == (MARTIN, "doubtful", _utc("2026-12-04T00:32:00"))
    assert verdict(MARTIN, FRIDAY).verdict == "doubtful" and verdict(JOKIC, FRIDAY) is None
    assert [e["players"] for e in night.scratches()] == [[MARTIN]]    # doubtful for tonight: a scratch
    with freeze_time("2026-12-04T15:05:00"):
        assert idle_reason() == "nothing_unread"


def test_a_claim_waiting_to_be_written_starts_a_run_at_the_months_cap_too(night, monkeypatch):
    monkeypatch.setattr(settings, "news_claims_live", False)
    doubtful_note()
    night.jev.script["Caleb Martin"] = answered("doubtful", cost=0.00005)
    night.run()
    monkeypatch.setattr(settings, "news_claims_monthly_cap_usd", 0.00004)
    with freeze_time(NOW):
        assert idle_reason() == "month_cap_reached"

    # Writing a claim asks nobody anything, so the cap does not hold it.
    monkeypatch.setattr(settings, "news_claims_live", True)
    with freeze_time(NOW):
        assert idle_reason() is None
    result, _, failures = night.run()

    assert (result.records_processed, failures, len(night.jev.states)) == (0, {}, 1)
    assert [(r.player_id, r.status) for r in logged()] == [(MARTIN, "doubtful")]
    with freeze_time(NOW):
        assert idle_reason() == "month_cap_reached"


def test_a_date_whose_claims_cannot_be_written_is_counted_and_written_by_the_next_run(night, monkeypatch):
    ruled_out_note()
    night.jev.script["Caleb Martin"] = answered("out")

    def connection_lost(*args, **kwargs):
        raise ConnectionError("server closed the connection unexpectedly")

    with monkeypatch.context() as broken:
        broken.setattr(news_claims, "record_claims", connection_lost)
        result, _, failures = night.run(FRIDAY_5PM)

    # The answer is stored (and paid for) whatever happens to the write.
    assert (result.records_processed, failures) == (1, {"claims_not_written": 1})
    assert len(claims()) == 1 and logged() == [] and night.scratches() == []
    with freeze_time("2026-12-04T22:05:00"):
        assert idle_reason() is None

    again, _, failures = night.run("2026-12-04T22:05:00")
    assert (again.records_processed, failures, len(night.jev.states)) == (0, {}, 1)
    assert verdict(MARTIN, FRIDAY).verdict == "out" and len(night.scratches()) == 1


def test_a_late_scratch_that_cannot_be_recorded_is_not_written_and_the_next_run_writes_both(night, monkeypatch):
    """The verdict and its event are one write. A claim kept without the event would never be
    handed over again (the log has it) and the verdict would never change again, so the swap the
    scratch calls for would never be made."""
    ruled_out_note()
    night.jev.script["Caleb Martin"] = answered("out")

    def no_bus(*args, **kwargs):
        raise ConnectionError("server closed the connection unexpectedly")

    with monkeypatch.context() as broken:
        broken.setattr(availability, "record_reactions", no_bus)
        result, _, failures = night.run(FRIDAY_5PM)

    assert (result.records_processed, failures) == (1, {"claims_not_written": 1})
    assert logged() == [] and verdict(MARTIN, FRIDAY) is None and night.scratches() == []
    with freeze_time("2026-12-04T22:05:00"):
        assert idle_reason() is None

    again, _, failures = night.run("2026-12-04T22:05:00")
    assert (again.records_processed, failures, len(night.jev.states)) == (0, {}, 1)
    assert verdict(MARTIN, FRIDAY).verdict == "out"
    [scratch] = night.scratches()
    assert [(c["player_id"], c["verdict"], c["source"]) for c in scratch["changes"]] == [(MARTIN, "out", "news_claim")]


def test_only_notes_that_can_say_whether_a_player_plays_are_asked_about(night):
    doubtful_note()
    item("Nikola Jokic: Triple-double in Wednesday's win", "Jokic totaled 31 points (12-19 FG).",
         players=(JOKIC,), kind="performance")
    item("Nuggets Sign Guard To Two-Way Deal", players=(JOKIC,), kind="transaction")
    item("Nikola Jokic: Starting Friday", "Jokic will start Friday against Utah.", players=(JOKIC,), kind="lineup")
    item("Nikola Jokic (wrist) dealing with soreness", players=(JOKIC,), kind="injury", source="espn_injuries")

    night.run()

    assert sorted(night.jev.asked) == ["Caleb Martin", "Nikola Jokić", "Nikola Jokić"]
    assert sorted((c.player_id, c.game_id) for c in claims()) == [(JOKIC, DEN_UTA), (JOKIC, DEN_UTA), (MARTIN, DAL_SAS)]


def test_a_player_with_no_game_ahead_or_no_team_is_not_asked_about(night):
    item("Luka Doncic: Questionable for Friday", players=(DONCIC,))
    item("Free Agent: Works out for Dallas", players=(FREE_AGENT,), kind="injury")

    result, skips, failures = night.run()

    assert (result.records_processed, night.jev.states, claims()) == (0, [], [])
    with freeze_time(NOW):
        assert idle_reason() == "nothing_unread"


def test_notes_about_players_with_no_game_ahead_never_hide_an_older_note_that_has_one(night, monkeypatch):
    # Such a pair is never asked about, so it stays unread for as long as its item is in
    # the lookback. Three of them newer than Martin's note fill the first pages of the unread.
    monkeypatch.setattr(news_claims, "PAGE", 2)
    note = doubtful_note()
    for n in range(3):
        item(f"Luka Doncic: Out again ({n})", "Doncic (calf) will not play.", players=(DONCIC,),
             published=f"2026-12-04T00:3{3 + n}:00", fetched=f"2026-12-04T00:3{6 + n}:00")
    night.jev.script["Caleb Martin"] = answered("doubtful")

    with freeze_time(NOW):
        assert idle_reason() is None
        assert [(ask.news_item_id, ask.player_id) for ask in unread(_utc(NOW), 1)] == [(note.id, MARTIN)]
    result, skipped, failed = night.run()

    assert night.jev.asked == ["Caleb Martin"]
    assert result.records_processed == 1 and not skipped and not failed
    with freeze_time(NOW):
        assert idle_reason() == "nothing_unread"


def test_a_roundup_that_names_many_players_and_an_item_past_the_lookback_are_left_out(night):
    Player.create(id=1, name="A One", name_normalized="a one")
    Player.create(id=2, name="B Two", name_normalized="b two")
    Player.create(id=3, name="C Three", name_normalized="c three")
    item("Injury roundup: five players questionable", players=(MARTIN, JOKIC, 1, 2, 3))
    item("Caleb Martin: Questionable for Friday", published="2026-12-03T10:00:00", fetched="2026-12-03T12:39:00")

    result, _, _ = night.run()

    assert result.records_processed == 0 and night.jev.states == []


def test_a_note_about_two_players_is_asked_about_each(night):
    item("Caleb Martin to start for Nikola Jokic", players=(MARTIN, JOKIC), kind="lineup")
    night.jev.script["Caleb Martin"] = answered("available")
    night.jev.script["Nikola Jokić"] = answered("out")

    night.run()

    assert sorted(night.jev.asked) == ["Caleb Martin", "Nikola Jokić"]
    assert {c.player_id: (c.status, c.game_id) for c in claims()} == {
        MARTIN: ("available", DAL_SAS), JOKIC: ("out", DEN_UTA)}


def test_a_note_written_after_the_tip_is_read_against_the_game_after(night):
    item("Caleb Martin: Won't return Friday", "Martin (ankle) won't return to Friday's game against the Spurs.",
         published="2026-12-05T02:10:00", fetched="2026-12-05T02:14:00")         # 9:10 PM ET, mid-game
    item("Caleb Martin: Undated note", published=None, fetched="2026-12-05T02:20:00")

    night.run("2026-12-05T02:25:00")

    assert [state["next_game"] for state in night.jev.states] == [
        "Sunday, December 6, 2026 at 7:00 PM ET, away at the Houston Rockets"] * 2
    undated, dated = sorted(claims(), key=lambda c: c.claimed_at, reverse=True)
    assert (dated.game_id, undated.game_id) == (DAL_HOU, DAL_HOU)
    # An item with no time of its own is timed by when it was fetched.
    assert undated.claimed_at.replace(tzinfo=timezone.utc) == _utc("2026-12-05T02:20:00")
    assert dated.blurb_status is None                # the regex reader sees Friday's game, not Sunday's


def test_a_refused_question_is_stored_empty_and_not_asked_again(night):
    doubtful_note()
    night.jev.script["Caleb Martin"] = REFUSED

    result, _, _ = night.run()

    (row,) = claims()
    assert result.records_processed == 1
    assert (row.states_status, row.status, row.probabilities, row.confidence) == (None, None, None, None)
    assert (row.blurb_status, row.cost_usd) == ("doubtful", COST)
    night.run("2026-12-04T00:45:00")
    assert len(night.jev.states) == 1


def test_a_failed_request_ends_the_run_and_the_next_run_asks_again(night):
    doubtful_note(fetched="2026-12-04T00:36:00")                                 # the newest: asked first
    item("Nikola Jokic: Probable for Friday", players=(JOKIC,))
    item("Nikola Jokic: Starting Friday", players=(JOKIC,), kind="lineup", fetched="2026-12-04T00:34:00")
    night.jev.script["Caleb Martin"] = answered("doubtful")
    night.jev.script["Nikola Jokić"] = Decision.failed("http_502", detail="Bad gateway", status_code=502)

    result, skips, failures = night.run()

    assert night.jev.asked == ["Caleb Martin", "Nikola Jokić"]                   # the third is never sent
    assert (result.records_processed, result.records_failed) == (1, 1)
    assert failures == {"jev_http_502": 1} and skips == {"not_asked": 1}
    assert [c.player_id for c in claims()] == [MARTIN]

    night.jev.script["Nikola Jokić"] = answered("probable")
    with freeze_time("2026-12-04T00:45:00"):
        assert idle_reason() is None                                             # the next tick starts a run
    again, skips, failures = night.run("2026-12-04T00:45:00")
    assert (again.records_processed, skips, failures) == (2, {}, {})
    assert sorted(c.player_id for c in claims()) == [JOKIC, JOKIC, MARTIN]


@pytest.mark.parametrize("status_code", [401, 402, 403])
def test_after_the_provider_refuses_the_account_the_trigger_holds_off_for_half_an_hour(night, status_code):
    doubtful_note()
    refusal = Decision.failed(f"http_{status_code}", detail="Insufficient credits", status_code=status_code)
    night.jev.script["Caleb Martin"] = refusal
    with freeze_time(NOW):
        assert idle_reason() is None

    _, _, failures = night.run()                                                 # 00:40: refused

    assert failures == {f"jev_http_{status_code}": 1} and claims() == []
    for at, reason in (
        ("2026-12-04T00:45:00", f"held_after_http_{status_code}"),               # the next news tick starts nothing
        ("2026-12-04T01:09:59", f"held_after_http_{status_code}"),
        ("2026-12-04T01:10:00", None),                                           # half an hour on, it asks again
    ):
        with freeze_time(at):
            assert idle_reason() == reason, at


def test_a_run_someone_forces_is_not_held_and_its_first_answer_ends_the_hold(night):
    doubtful_note()
    night.jev.script["Caleb Martin"] = Decision.failed("http_402", detail="Insufficient credits", status_code=402)
    night.run()
    night.run("2026-12-04T00:44:00")                                             # forced, refused again
    assert night.jev.asked == ["Caleb Martin", "Caleb Martin"]
    with freeze_time("2026-12-04T01:12:00"):
        assert idle_reason() == "held_after_http_402"                            # held from the later refusal

    night.jev.script["Caleb Martin"] = answered("doubtful")                      # the credits are there
    result, _, failures = night.run("2026-12-04T00:50:00")                       # the dashboard's Run

    assert (result.records_processed, failures) == (1, {})
    item("Nikola Jokic: Probable for Friday", players=(JOKIC,), fetched="2026-12-04T00:51:00")
    with freeze_time("2026-12-04T00:55:00"):
        assert idle_reason() is None                                             # the next tick starts a run


@pytest.mark.parametrize("reason, status_code", [("http_429", 429), ("http_502", 502), ("timeout", None)])
def test_a_failure_that_is_not_about_the_account_holds_nothing(night, reason, status_code):
    doubtful_note()
    night.jev.script["Caleb Martin"] = Decision.failed(reason, detail="try later", status_code=status_code)

    _, _, failures = night.run()

    assert failures == {f"jev_{reason}": 1}
    with freeze_time("2026-12-04T00:45:00"):
        assert idle_reason() is None


def test_a_run_asks_about_the_newest_first_and_no_more_than_its_cap(night, monkeypatch):
    monkeypatch.setattr(settings, "news_claims_max_per_run", 2)
    item("Caleb Martin: oldest", fetched="2026-12-04T00:10:00")
    item("Caleb Martin: newest", fetched="2026-12-04T00:38:00")
    item("Caleb Martin: middle", fetched="2026-12-04T00:20:00")

    night.run()
    assert [state["text"] for state in night.jev.states] == ["Caleb Martin: newest", "Caleb Martin: middle"]
    night.run("2026-12-04T00:45:00")
    assert [state["text"] for state in night.jev.states][2:] == ["Caleb Martin: oldest"]


def test_nothing_is_asked_once_the_months_requests_have_cost_the_cap(night, monkeypatch):
    monkeypatch.setattr(settings, "news_claims_monthly_cap_usd", 0.00003)
    for n in range(3):
        item(f"Caleb Martin: note {n}", fetched=f"2026-12-04T00:3{n}:00")
    night.jev.script["Caleb Martin"] = answered("doubtful", cost=0.000017)

    result, skips, _ = night.run()

    # Two requests reach the cap (0.000034 of 0.00003); the third waits for a month with room.
    assert (result.records_processed, skips) == (2, {"month_cap_reached": 1})
    with freeze_time(NOW):
        assert month_spend(_utc(NOW)) == pytest.approx(0.000034)
        assert idle_reason() == "month_cap_reached"
    again, _, _ = night.run("2026-12-04T00:45:00")
    assert again.records_processed == 0 and len(night.jev.states) == 2
    # Last month's spend is last month's: January has room again.
    with freeze_time("2027-01-01T00:10:00"):
        assert month_spend(datetime.now(timezone.utc)) == 0


def test_an_answer_that_comes_without_its_cost_still_counts_toward_the_months_cap(night, monkeypatch):
    # The API is in alpha: were `usage.cost` to go missing, every request would read as free
    # and the cap would never be reached. An unpriced request counts as several usual ones.
    monkeypatch.setattr(settings, "news_claims_monthly_cap_usd", UNKNOWN_COST_USD * 1.5)
    for n in range(3):
        item(f"Caleb Martin: note {n}", fetched=f"2026-12-04T00:3{n}:00")
    unpriced = answered("doubtful")
    night.jev.script["Caleb Martin"] = Decision(ok=True, model=MODEL, input_tokens=0, cost_usd=None,
                                                status_code=200, answers=unpriced.answers)

    result, skips, failures = night.run()

    assert (result.records_processed, skips, failures) == (2, {"month_cap_reached": 1}, {})
    assert [row.cost_usd for row in claims()] == [UNKNOWN_COST_USD, UNKNOWN_COST_USD]
    assert [row.status for row in claims()] == ["doubtful", "doubtful"]      # the answers are kept
    with freeze_time(NOW):
        assert month_spend(_utc(NOW)) == pytest.approx(UNKNOWN_COST_USD * 2)
        assert idle_reason() == "month_cap_reached"


def test_a_run_forced_before_the_table_exists_asks_nothing_and_does_not_fail(night, monkeypatch):
    # The dashboard's Run skips the gate; with the backend's migration not applied yet the run is idle.
    doubtful_note()
    monkeypatch.setattr(news_claims, "TABLE_SQL", "SELECT to_regclass('nba.not_migrated_yet') IS NOT NULL")
    spent = []
    monkeypatch.setattr(news_claims, "month_spend", lambda now: spent.append(now) or 0.0)

    result, skips, failures = night.run()

    assert (result.records_processed, skips, failures) == (0, {}, {})
    assert night.jev.states == [] and spent == []        # the table was never read


def test_the_trigger_is_idle_without_a_key_when_switched_off_or_with_nothing_unread(night, monkeypatch):
    with freeze_time(NOW):
        assert idle_reason() == "nothing_unread"
        doubtful_note()
        assert idle_reason() is None
        assert [a.player for a in unread(datetime.now(timezone.utc), 5)] == ["Caleb Martin"]
        monkeypatch.setattr(news_claims, "TABLE_SQL", "SELECT to_regclass('nba.not_migrated_yet') IS NOT NULL")
        assert idle_reason() == "table_missing"
        monkeypatch.setattr(settings, "openrouter_api_key", SecretStr("  "))
        assert idle_reason() == "no_key"
        monkeypatch.setattr(settings, "openrouter_api_key", None)
        assert idle_reason() == "no_key"
        monkeypatch.setattr(settings, "news_claims_enabled", False)
        assert idle_reason() == "switched_off"


def test_a_run_without_a_key_or_switched_off_asks_nothing(night, monkeypatch):
    doubtful_note()
    night.jev.enabled = False
    result, skips, failures = night.run()
    assert (result.records_processed, skips, failures, night.jev.states) == (0, {}, {}, [])

    night.jev.enabled = True
    monkeypatch.setattr(settings, "news_claims_enabled", False)
    night.run()
    assert night.jev.states == [] and claims() == []
