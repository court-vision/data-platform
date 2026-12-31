"""
The Availability page's reads against Postgres (services/facts/availability_scorecard.py):
the report log, the slate and the players in, the scorecard out. Which outcome
each pattern of reports gets is tested in tests/unit/test_availability_scorecard.py;
this is the window, the dates it scores, and what each call is told about its player.

Wednesday Nov 4 has Knicks-Celtics at 7:30 PM ET (00:30 UTC) and Lakers-Warriors
at 10 (03:00 UTC); it is 8 PM ET, between the two, and Knicks-Celtics' stats are
in. Tuesday's only game tipped before the pipeline first polled the date, so
Tuesday is not scored.
"""

from __future__ import annotations

from datetime import date, datetime, time

import pytest

from cv_core.db.models.nba.availability import AvailabilityReport
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from services.facts.transformers import normalize_name
from services.facts.availability_scorecard import build_scorecard

pytestmark = pytest.mark.integration

TUESDAY, WEDNESDAY = date(2026, 11, 3), date(2026, 11, 4)
NOW = datetime.fromisoformat("2026-11-05T01:00:00+00:00")
KNICKS_CELTICS, LAKERS_WARRIORS, TUESDAY_GAME = "0022600151", "0022600152", "0022600140"
BRUNSON, HART, TATUM, JAMES, CURRY, NOBODY = 1628973, 1628404, 1628369, 2544, 201939, 1641000
PLAYERS = {
    BRUNSON: ("Jalen Brunson", "NYK"),
    HART: ("Josh Hart", "NYK"),
    TATUM: ("Jayson Tatum", "BOS"),
    JAMES: ("LeBron James", "LAL"),
    CURRY: ("Stephen Curry", "GSW"),
    NOBODY: ("Free Agent", None),
}
CONFIDENCE = {"nba_boxscore": 100, "espn_injuries": 80, "espn_fantasy": 70}


def report(pid: int, day: date, source: str, status: str, at: str, game_id: str | None = None) -> None:
    AvailabilityReport.create(
        player=pid, game_date=day, source=source, status=status, game_id=game_id,
        observed_at=datetime.fromisoformat(at), confidence=CONFIDENCE[source],
    )


@pytest.fixture
def log(integration_db):
    for pid, (name, team) in PLAYERS.items():
        Player.create(id=pid, name=name, name_normalized=normalize_name(name))
        if team:
            PlayerProfile.create(player=pid, team=team, to_year=None)
    Game.create(game_id=TUESDAY_GAME, game_date=TUESDAY, season="2026-27", home_team="NYK", away_team="MIA",
                start_time_et=time(19, 30))
    Game.create(game_id=KNICKS_CELTICS, game_date=WEDNESDAY, season="2026-27", home_team="NYK", away_team="BOS",
                start_time_et=time(19, 30))
    Game.create(game_id=LAKERS_WARRIORS, game_date=WEDNESDAY, season="2026-27", home_team="LAL", away_team="GSW",
                start_time_et=time(22, 0))

    # Tuesday: first polled at 10 PM ET, after its 7:30 tip.
    report(BRUNSON, TUESDAY, "espn_injuries", "out", "2026-11-04T03:00:00")
    report(BRUNSON, TUESDAY, "espn_fantasy", "out", "2026-11-04T03:00:00")

    # Wednesday's first polls, at 6 AM ET.
    report(HART, WEDNESDAY, "espn_injuries", "out", "2026-11-04T11:00:00")
    report(HART, WEDNESDAY, "espn_fantasy", "out", "2026-11-04T11:00:00")
    report(NOBODY, WEDNESDAY, "espn_injuries", "out", "2026-11-04T11:00:00")
    # Brunson is ruled out at 3 PM ET; ESPN fantasy follows at 4:15.
    report(BRUNSON, WEDNESDAY, "espn_injuries", "out", "2026-11-04T20:00:00")
    report(BRUNSON, WEDNESDAY, "espn_fantasy", "out", "2026-11-04T21:15:00")
    # Tatum is listed out and plays.
    report(TATUM, WEDNESDAY, "espn_injuries", "out", "2026-11-04T22:00:00")
    # Curry's game has not tipped.
    report(CURRY, WEDNESDAY, "espn_fantasy", "out", "2026-11-04T23:00:00")
    # The Knicks-Celtics box score at the tip. It lists Brunson ACTIVE though he
    # sits (teams must dress 13); the result is the stats line, not the list.
    for pid, status in ((BRUNSON, "active"), (HART, "inactive"), (TATUM, "active")):
        report(pid, WEDNESDAY, "nba_boxscore", status, "2026-11-05T00:31:00", game_id=KNICKS_CELTICS)
    # Who played Knicks-Celtics: Tatum, for the whole game so far.
    line(TATUM, "BOS", KNICKS_CELTICS)
    # LeBron sits a game in which no source named him.
    report(JAMES, WEDNESDAY, "nba_boxscore", "inactive", "2026-11-05T03:01:00", game_id=LAKERS_WARRIORS)


def line(pid: int, team: str, game_id: str, day: date = WEDNESDAY) -> None:
    PlayerGameStats.create(
        player=pid, team=team, game_date=day, game=game_id, fpts=20, pts=10, reb=3, ast=2, stl=1, blk=0,
        tov=1, min=30, fgm=4, fga=9, fg3m=1, fg3a=3, ftm=1, fta=2,
    )


def test_scores_the_covered_dates_and_names_each_player(log):
    card = build_scorecard(2, now=NOW)

    assert (card.since, card.until, card.available) == (TUESDAY, WEDNESDAY, True)
    assert [(d.game_date, d.games, d.covered, d.calls) for d in card.dates] == [
        (WEDNESDAY, 2, True, 4),
        (TUESDAY, 1, False, 0),
    ]
    assert card.dates[0].first_poll == datetime.fromisoformat("2026-11-04T11:00:00+00:00")
    assert card.dates[0].first_tip == datetime.fromisoformat("2026-11-05T00:30:00+00:00")

    # By tip, and within a game the false outs first.
    assert [(c.name, c.team, c.outcome) for c in card.calls] == [
        ("Jayson Tatum", "BOS", "false_out"),
        ("Jalen Brunson", "NYK", "us_first"),
        ("Josh Hart", "NYK", "carried"),
        ("Stephen Curry", "GSW", "pending"),
    ]
    brunson = card.calls[1]
    assert (brunson.game_id, brunson.lead_minutes, brunson.ours_by) == (KNICKS_CELTICS, 75.0, "espn_injuries")
    assert (brunson.played, card.calls[0].played, card.calls[3].played) == (False, True, None)

    s = card.summary
    assert (s.races, s.us_first, s.carried, s.pending, s.false_outs, s.false_outs_floor) == (1, 1, 1, 1, 1, 0)
    assert s.first_share == 1.0
    assert not s.gate_met  # Tatum's false out was ours


def test_a_news_claim_written_days_ahead_is_no_first_read_of_the_date_and_wins_no_race_espn_opened_with(log):
    # Hart, out at both of Wednesday's first reads, was out on a note two days before; so was
    # LeBron, whom ESPN never had out and no stats line shows playing.
    for pid, game_id in ((HART, KNICKS_CELTICS), (JAMES, LAKERS_WARRIORS)):
        AvailabilityReport.create(
            player=pid, game_date=WEDNESDAY, source="news_claim", status="out", game_id=game_id,
            observed_at=datetime.fromisoformat("2026-11-02T20:00:00"),
            source_time=datetime.fromisoformat("2026-11-02T19:50:00"), confidence=58,
        )

    card = build_scorecard(2, now=NOW)

    assert card.dates[0].first_poll == datetime.fromisoformat("2026-11-04T11:00:00+00:00")     # not Monday evening
    hart = next(c for c in card.calls if c.name == "Josh Hart")
    assert (hart.outcome, hart.ours_by, hart.lead_minutes) == ("carried", "news_claim", 2340.0)
    # LeBron's game has not tipped: the claim is a call of ours, waiting on the result.
    james = next(c for c in card.calls if c.name == "LeBron James")
    assert (james.outcome, james.ours_by, james.espn_at) == ("pending", "news_claim", None)
    assert (card.summary.races, card.summary.us_first, card.summary.carried) == (1, 1, 1)


def test_a_tipped_game_without_its_stats_is_not_graded_yet(log):
    PlayerGameStats.delete().execute()

    card = build_scorecard(2, now=NOW)

    assert {(c.name, c.outcome) for c in card.calls} == {
        ("Jalen Brunson", "pending"), ("Josh Hart", "pending"), ("Jayson Tatum", "pending"),
        ("Stephen Curry", "pending"),
    }
    assert card.summary.races == 0


def test_a_date_espn_fantasy_never_read_before_the_tip_is_not_scored(log):
    AvailabilityReport.delete().where(
        (AvailabilityReport.game_date == WEDNESDAY) & (AvailabilityReport.source == "espn_fantasy")
    ).execute()

    card = build_scorecard(2, now=NOW)

    assert [(d.game_date, d.covered) for d in card.dates] == [(WEDNESDAY, False), (TUESDAY, False)]
    assert card.calls == []
    assert card.summary.races == 0


def test_an_empty_window_is_not_available(log):
    card = build_scorecard(1, now=datetime.fromisoformat("2026-11-20T18:00:00+00:00"))

    assert not card.available
    assert card.dates == []
    assert card.calls == []
