"""
The injury-report history load against Postgres: which days it asks the league's
archive for, what it keeps of a report, how it tells who is meant, and what a
later run does with the days it has.

The archive is a stand-in that has two real reports (tests/fixtures/nba_injury_report/):
the 5:30 PM ones of Oct 24 and Nov 18, 2019, in the two layouts the league used first.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from db.models.nba import InjuryReport, InjuryReportLine
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.players import Player
from pipelines import injury_report_history
from pipelines.extractors.nba_injury_report import NbaInjuryReportExtractor
from pipelines.injury_report_history import InjuryReportHistoryPipeline
from schemas.common import ApiStatus
from services.live_projection_shapes import LINE_KEYS

pytestmark = pytest.mark.integration

SEASON = "2019-20"
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nba_injury_report"
OCT_24, NOV_18 = date(2019, 10, 24), date(2019, 11, 18)
ON_FILE = {OCT_24: "Injury-Report_2019-10-24_05PM.pdf", NOV_18: "Injury-Report_2019-11-18_05PM.pdf"}

GRIFFIN, NANCE, NANCE_SR, ALLEN, OTHER_ALLEN, WINDLER = 1, 2, 3, 4, 5, 6


@pytest.fixture(autouse=True)
def archive(monkeypatch):
    """The league's archive, and the days it was asked for."""
    asked: list[date] = []

    def fetch_evening(self, day: date):
        asked.append(day)
        return (FIXTURES / ON_FILE[day]).read_bytes() if day in ON_FILE else None

    monkeypatch.setattr(NbaInjuryReportExtractor, "fetch_evening", fetch_evening)
    monkeypatch.setattr(injury_report_history, "today_et", lambda now=None: date(2020, 9, 1))
    return asked


@pytest.fixture(autouse=True)
def season(clean_integration_tables):
    """Two nights of the season, and the players two names could be."""
    for pid, name in ((GRIFFIN, "blake griffin"), (NANCE, "larry nance jr."), (NANCE_SR, "larry nance"),
                      (ALLEN, "kadeem allen"), (OTHER_ALLEN, "kadeem allen"), (WINDLER, "dyl windler")):
        Player.create(id=pid, name=name.title(), name_normalized=name)
    for n, (day, home, away) in enumerate(((OCT_24, "DET", "ATL"), (NOV_18, "NYK", "CLE"))):
        Game.create(game_id=f"00219{n:05d}", game_date=day, season=SEASON, home_team=home, away_team=away, status="final")
    # an exhibition is no night of the season's
    Game.create(game_id="0011900001", game_date=date(2019, 10, 5), season=SEASON, home_team="NYK", away_team="CLE",
                status="final")
    for pid, team in ((ALLEN, "NYK"), (OTHER_ALLEN, "CLE"), (WINDLER, "CLE")):
        PlayerGameStats.create(player=pid, team=team, game="0021900001", game_date=NOV_18, season=SEASON, min=5, fpts=0,
                               **{stat: 0 for stat in LINE_KEYS})


def _run(**options):
    return InjuryReportHistoryPipeline()._run_sync(options={"seasons": [SEASON], **options})


def _line(day: date, listed_as: str) -> InjuryReportLine:
    return InjuryReportLine.get((InjuryReportLine.report == day) & (InjuryReportLine.listed_as == listed_as))


def test_a_season_asks_for_the_report_of_each_night_and_of_the_day_before(archive):
    result = _run()

    assert result.status == ApiStatus.SUCCESS, result.error
    assert archive == [OCT_24 - timedelta(days=1), OCT_24, NOV_18 - timedelta(days=1), NOV_18]
    states = {r.report_day: r.state for r in InjuryReport.select()}
    assert states == {OCT_24 - timedelta(days=1): "missing", OCT_24: "read", NOV_18 - timedelta(days=1): "missing",
                      NOV_18: "read"}
    assert result.records_processed == InjuryReportLine.select().count() > 100


def test_a_report_is_kept_with_its_stamp_its_lines_and_who_had_not_filed():
    _run()

    report = InjuryReport.get_by_id(OCT_24)
    assert report.issued_at == datetime(2019, 10, 24, 21, 30, tzinfo=timezone.utc) and report.unread_rows == 0
    assert ["2019-10-25", "MEM"] in report.not_filed and ["2019-10-24", "DET"] not in report.not_filed
    griffin = _line(OCT_24, "Griffin, Blake")
    assert (griffin.game_date, griffin.team, griffin.player_id, griffin.status) == (OCT_24, "DET", GRIFFIN, "out")
    assert griffin.reason == "Injury/Illness - Left Hamstring/Posterior Knee Soreness"
    # the next day's games are on it too, and a player nobody knows keeps his line
    batum = _line(OCT_24, "Batum, Nicolas")
    assert (batum.game_date, batum.player_id) == (OCT_24 + timedelta(days=1), None)


def test_a_name_two_players_have_is_the_one_on_that_team():
    _run()

    assert _line(NOV_18, "Allen, Kadeem").player_id == ALLEN            # the Knick, not the Cavalier
    assert _line(NOV_18, "Nance Jr., Larry").player_id == NANCE         # his own suffix before his father's name
    assert _line(NOV_18, "Windler, Dylan").player_id == WINDLER         # a teammate whose first name starts alike


def test_a_day_that_is_stored_is_not_asked_for_again_unless_forced(archive):
    _run()
    first = InjuryReportLine.select().count()
    archive.clear()

    again = _run()
    assert again.status == ApiStatus.SUCCESS and again.records_processed == 0 and archive == []

    # a day that was cut short is all a second run reads
    InjuryReport.delete().where(InjuryReport.report_day == NOV_18).execute()
    _run()
    assert archive == [NOV_18] and InjuryReportLine.select().count() == first

    archive.clear()
    _run(force=True)
    assert len(archive) == 4 and InjuryReportLine.select().count() == first


def test_a_report_that_cannot_be_read_is_marked_and_the_rest_are_loaded(monkeypatch):
    monkeypatch.setitem(ON_FILE, OCT_24, "../espn_injuries_2026-10-15.json")

    assert _run().status == ApiStatus.SUCCESS
    assert InjuryReport.get_by_id(OCT_24).state == "unread"
    assert InjuryReport.get_by_id(NOV_18).state == "read"


def test_a_day_that_could_not_be_read_is_tried_again(monkeypatch, archive):
    real = ON_FILE[OCT_24]
    monkeypatch.setitem(ON_FILE, OCT_24, "../espn_injuries_2026-10-15.json")
    _run()
    archive.clear()

    monkeypatch.setitem(ON_FILE, OCT_24, real)
    _run()
    assert archive == [OCT_24] and InjuryReport.get_by_id(OCT_24).state == "read"


@pytest.mark.parametrize("now", (None, "../espn_injuries_2026-10-15.json"), ids=("gone", "unreadable"))
def test_a_report_read_once_stays_when_a_later_read_finds_nothing(monkeypatch, now):
    _run()
    lines = InjuryReportLine.select().where(InjuryReportLine.report == OCT_24).count()
    if now is None:
        monkeypatch.delitem(ON_FILE, OCT_24)
    else:
        monkeypatch.setitem(ON_FILE, OCT_24, now)

    assert _run(force=True).status == ApiStatus.SUCCESS
    assert InjuryReport.get_by_id(OCT_24).state == "read"
    assert InjuryReportLine.select().where(InjuryReportLine.report == OCT_24).count() == lines > 0


def test_with_no_season_named_it_goes_from_the_archives_first_to_this_one(monkeypatch, archive):
    loaded: list[str] = []
    monkeypatch.setattr(InjuryReportHistoryPipeline, "_season", lambda self, ctx, season, *, force: loaded.append(season))
    monkeypatch.setattr(injury_report_history.settings, "nba_season", "2026-27")
    InjuryReportHistoryPipeline()._run_sync(options=None)
    assert (loaded[0], loaded[-1], len(loaded)) == ("2019-20", "2026-27", 8)
