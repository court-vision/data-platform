"""
The news claims scorecard's reads against Postgres (services/pages/news_claims_scorecard.py):
the stored readings, the games, who played and the NBA report's rows in, the scorecard
out. How one reading is graded is in tests/unit/test_news_claims_scorecard.py; this is
the window, the result each reading is given, and what the report's lead is measured from.

It is Saturday Dec 5, 2026, 11 AM ET. Dallas hosted San Antonio on Friday (stats in) and
plays at Houston on Sunday; Denver hosted Utah on Friday, and that game's stats are not
in. The NBA report was read for Friday and Sunday, not for the Tuesday before.
"""

from __future__ import annotations

from datetime import date, datetime, time, timezone
from typing import Optional

import pytest
from pydantic import SecretStr

from core.settings import settings
from cv_core.db.models.nba.availability import AvailabilityReport
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.news import NewsItem
from cv_core.db.models.nba.news_claims import NewsClaim
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from pipelines import news_claims
from services.facts.transformers.news_claims import STATUSES
from services.pages import news_claims_scorecard
from services.pages.news_claims_scorecard import build_news_claims_scorecard

pytestmark = pytest.mark.integration

MARTIN, DAVIS, JOKIC, MURRAY = 1628997, 203076, 203999, 1627750
PLAYERS = {MARTIN: ("Caleb Martin", "DAL"), DAVIS: ("Anthony Davis", "DAL"), JOKIC: ("Nikola Jokić", "DEN"),
           MURRAY: ("Jamal Murray", "DEN")}
TUESDAY, FRIDAY, SUNDAY = date(2026, 12, 1), date(2026, 12, 4), date(2026, 12, 6)
DAL_TUE, DAL_SAS, DEN_UTA, DAL_HOU = "0022600280", "0022600310", "0022600311", "0022600340"
NOW = datetime.fromisoformat("2026-12-05T16:00:00+00:00")


def _utc(at: str) -> datetime:
    return datetime.fromisoformat(at).replace(tzinfo=timezone.utc)


def claim(pid: int, day: date, game_id: str, status: Optional[str], *, fetched: str, states: Optional[float] = 0.97,
          chance: float = 0.9, resolver: Optional[str] = None, source: str = "rotowire_rss",
          headline: str = "A note", cost: float = 0.00002) -> NewsClaim:
    at = _utc(fetched)
    item = NewsItem.create(source=source, source_item_id=f"{source}-{pid}-{fetched}", headline=headline,
                           kind="availability", published_at=at, fetched_at=at, url="https://example.com/note")
    rest = round((1 - chance) / 4, 4)
    return NewsClaim.create(
        news_item=item, player=pid, game_date=day, game_id=game_id, claimed_at=at,
        states_status=states if status else None, status=status, confidence=0.8 if status else None,
        probabilities={s: (chance if s == status else rest) for s in STATUSES} if status else None,
        blurb_status=resolver, model="typesafe/jev-1.14-20261014", input_tokens=780, cost_usd=cost,
        created_at=at.replace(second=30),
    )


def said(pid: int, day: date, status: str, at: str) -> None:
    AvailabilityReport.create(player=pid, game_date=day, source="nba_report", status=status,
                              observed_at=_utc(at), confidence=90)


def line(pid: int, team: str, game_id: str, day: date) -> None:
    PlayerGameStats.create(
        player=pid, team=team, game_date=day, game=game_id, fpts=20, pts=10, reb=3, ast=2, stl=1, blk=0,
        tov=1, min=30, fgm=4, fga=9, fg3m=1, fg3a=3, ftm=1, fta=2,
    )


@pytest.fixture
def week(integration_db, monkeypatch):
    for pid, (name, team) in PLAYERS.items():
        Player.create(id=pid, name=name, name_normalized=name.lower().strip())
        PlayerProfile.create(player=pid, team=team, to_year=None)
    for game_id, day, home, away, tip in (
        (DAL_TUE, TUESDAY, "DAL", "MIA", time(20, 30)),
        (DAL_SAS, FRIDAY, "DAL", "SAS", time(20, 30)),
        (DEN_UTA, FRIDAY, "DEN", "UTA", time(21, 0)),
        (DAL_HOU, SUNDAY, "HOU", "DAL", None),                       # no start time yet
    ):
        Game.create(game_id=game_id, game_date=day, season="2026-27", home_team=home, away_team=away, start_time_et=tip)
    monkeypatch.setattr(settings, "openrouter_api_key", SecretStr("sk-or-test"))
    monkeypatch.setattr(settings, "news_claims_monthly_cap_usd", 2.0)

    # Friday, Dallas: Martin doubtful in the news 55 minutes before the report says so. He sat.
    claim(MARTIN, FRIDAY, DAL_SAS, "doubtful", fetched="2026-12-04T00:35:00", resolver="doubtful",
          headline="Caleb Martin: Doubtful for Friday")
    said(MARTIN, FRIDAY, "questionable", "2026-12-03T22:30:00")
    said(MARTIN, FRIDAY, "doubtful", "2026-12-04T01:30:00")
    # Davis: the model reads "available" where our reader reads nothing; he played.
    claim(DAVIS, FRIDAY, DAL_SAS, "available", fetched="2026-12-04T20:00:00", headline="Anthony Davis: Good to go")
    line(DAVIS, "DAL", DAL_SAS, FRIDAY)
    # A recap fetched after the tip: read, graded, and timed against no report.
    claim(DAVIS, FRIDAY, DAL_SAS, "available", fetched="2026-12-05T04:00:00", source="espn_player_news",
          headline="Anthony Davis: Double-double in win")
    said(DAVIS, FRIDAY, "available", "2026-12-05T04:30:00")
    # Friday, Denver: the game's stats are not in.
    claim(JOKIC, FRIDAY, DEN_UTA, "out", fetched="2026-12-04T19:00:00", resolver="out", source="espn_injuries")
    # Sunday, still ahead: a claim, a reading below the floor, and a refusal.
    claim(MARTIN, SUNDAY, DAL_HOU, "questionable", fetched="2026-12-05T15:00:00")
    claim(DAVIS, SUNDAY, DAL_HOU, "out", fetched="2026-12-05T15:10:00", states=0.3)
    claim(MURRAY, SUNDAY, DAL_HOU, None, fetched="2026-12-05T15:20:00")
    said(MARTIN, SUNDAY, "probable", "2026-12-05T15:30:00")
    # Tuesday: out of a 3-day window, and no report was read for it.
    claim(MARTIN, TUESDAY, DAL_TUE, "out", fetched="2026-12-01T15:00:00", resolver="out")


def test_grades_each_reading_about_the_window_and_the_games_ahead(week):
    card = build_news_claims_scorecard(3, now=NOW)

    assert (card.since, card.until, card.available, card.calls_limit) == (date(2026, 12, 3), date(2026, 12, 5), True, 1000)
    # Newest reading first; Tuesday's is outside the three days
    assert [(c.name, c.game_date, c.claim, c.played, c.grade) for c in card.calls] == [
        ("Jamal Murray", SUNDAY, None, None, None),
        ("Anthony Davis", SUNDAY, None, None, None),
        ("Caleb Martin", SUNDAY, "questionable", None, "pending"),
        ("Anthony Davis", FRIDAY, "available", True, "right"),
        ("Anthony Davis", FRIDAY, "available", True, "right"),
        ("Nikola Jokić", FRIDAY, "out", None, "pending"),            # tipped, its stats are not in
        ("Caleb Martin", FRIDAY, "doubtful", False, "right"),
    ]
    martin = card.calls[-1]
    assert (martin.team, martin.game_id, martin.source, martin.headline) == (
        "DAL", DAL_SAS, "rotowire_rss", "Caleb Martin: Doubtful for Friday")
    assert martin.tip == datetime.fromisoformat("2026-12-05T01:30:00+00:00")
    assert (martin.resolver, martin.agreement, martin.resolver_grade) == ("doubtful", "same", "right")
    assert martin.url == "https://example.com/note"
    assert card.calls[2].tip is None                                 # Sunday's game has no start time yet
    assert (card.calls[1].status, card.calls[1].states_status) == ("out", 0.3)

    s = card.summary
    assert (s.readings, s.claims, s.no_claim, s.refused) == (7, 5, 1, 1)
    assert (s.jev.right, s.jev.wrong, s.jev.pending) == (3, 0, 2)
    assert (s.resolver.read, s.resolver.right, s.resolver.pending) == (2, 1, 1)
    assert {row.agreement: row.readings for row in s.agreements} == {
        "same": 2, "differ": 0, "jev_only": 3, "resolver_only": 0, "neither": 2,
    }
    assert [(row.source, row.readings) for row in s.sources] == [
        ("rotowire_rss", 5), ("espn_injuries", 1), ("espn_player_news", 1),
    ]
    assert (s.input_tokens, s.cost_usd, s.month_cap_usd) == (7 * 780, pytest.approx(0.00014), 2.0)
    assert s.month_spent_usd == pytest.approx(0.00016)               # the month's, Tuesday's included


def test_the_lead_is_measured_from_the_item_and_only_for_claims_we_had_before_the_tip(week):
    card = build_news_claims_scorecard(3, now=NOW)

    leads = {(c.name, c.game_date, c.source): (c.report_at, c.lead_minutes) for c in card.calls}
    assert leads[("Caleb Martin", FRIDAY, "rotowire_rss")] == (_utc("2026-12-04T01:30:00"), 55.0)
    assert leads[("Caleb Martin", SUNDAY, "rotowire_rss")] == (None, None)          # the report says probable
    assert leads[("Anthony Davis", FRIDAY, "rotowire_rss")] == (None, None)         # the report said so only after the tip
    assert leads[("Anthony Davis", FRIDAY, "espn_player_news")] == (None, None)     # we had the recap after the tip
    assert leads[("Nikola Jokić", FRIDAY, "espn_injuries")] == (None, None)         # the report never named him

    s = card.summary
    # Martin's Friday note, Davis's pre-game note and Jokić. Not the recap, and not Martin's
    # Sunday claim: its game has no start time yet, so nothing says it came ahead of the tip
    assert (s.report_covered, s.report_matched, s.news_first, s.report_first, s.median_lead_minutes) == (3, 1, 1, 0, 55.0)

    Game.update(start_time_et=time(19, 0)).where(Game.game_id == DAL_HOU).execute()
    assert build_news_claims_scorecard(3, now=NOW).summary.report_covered == 4       # with a tip, it counts


def test_a_date_the_report_was_not_read_for_counts_toward_no_lead(week):
    card = build_news_claims_scorecard(7, now=NOW)

    tuesday = card.calls[-1]
    assert (tuesday.game_date, tuesday.claim, tuesday.played, tuesday.grade) == (TUESDAY, "out", None, "pending")
    assert card.summary.readings == 8 and card.summary.report_covered == 3


def test_the_result_waits_for_the_tip_and_for_the_games_stats(week):
    line(MARTIN, "DAL", DAL_HOU, SUNDAY)                             # a line that cannot be: the game is ahead
    Game.update(start_time_et=time(19, 0)).where(Game.game_id == DAL_HOU).execute()
    before = build_news_claims_scorecard(3, now=NOW)
    assert [c.played for c in before.calls if c.game_date == SUNDAY] == [None, None, None]

    after = build_news_claims_scorecard(3, now=datetime.fromisoformat("2026-12-07T05:00:00+00:00"))
    sunday = {c.name: (c.played, c.grade) for c in after.calls if c.game_date == SUNDAY}
    assert sunday == {"Caleb Martin": (True, "open"), "Anthony Davis": (False, None), "Jamal Murray": (False, None)}


def test_nothing_stored_or_no_table_is_an_empty_scorecard(week, monkeypatch):
    NewsClaim.delete().execute()
    empty = build_news_claims_scorecard(7, now=NOW)
    assert (empty.available, empty.calls, empty.summary.readings, empty.summary.month_cap_usd) == (False, [], 0, 2.0)

    monkeypatch.setattr(news_claims, "TABLE_SQL", "SELECT to_regclass('nba.not_migrated_yet') IS NOT NULL")
    missing = build_news_claims_scorecard(7, now=NOW)
    assert (missing.available, missing.summary.month_spent_usd) == (False, 0.0)


def test_the_page_gets_the_newest_readings_and_the_summary_counts_them_all(week, monkeypatch):
    monkeypatch.setattr(news_claims_scorecard, "CALLS_LIMIT", 3)

    card = build_news_claims_scorecard(3, now=NOW)

    assert (len(card.calls), card.calls_limit, card.summary.readings) == (3, 3, 7)
    assert [c.game_date for c in card.calls] == [SUNDAY, SUNDAY, SUNDAY]
