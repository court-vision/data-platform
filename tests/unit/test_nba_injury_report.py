"""
The NBA injury report's parser and stamp rules (pipelines/extractors/nba_injury_report.py),
against real reports kept as they were published
(tests/fixtures/nba_injury_report/):

    2019-10-24 05:30 PM   the first weeks of the league's archive: the reason ahead of
                          the status, and a column of its own for the kind of absence
    2019-11-18 05:30 PM   the month after: the same without that column

    2026-12-03 07:30 PM   every team filed; Caleb Martin is Doubtful for the next
                          day's game, the line the lane of 2026-12-04 never saw
    2026-12-04 05:00 PM   tomorrow's teams NOT YET SUBMITTED, and a game with one
                          side (Boston) not in the table at all
    2026-12-05 06:00 PM   five pages; reasons that wrap above and below a
                          player's line, a block that runs over a page break,
                          Probable, and a name the league lists family name first
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from pipelines.extractors.nba_injury_report import (
    InjuryReport,
    NbaInjuryReportExtractor,
    ReportLayoutError,
    ReportTeam,
    evening_urls,
    parse_injury_report,
    report_stamp,
    report_url,
)
from pipelines.transformers.availability import ET

pytestmark = pytest.mark.unit

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nba_injury_report"


def load(name: str) -> InjuryReport:
    return parse_injury_report((FIXTURES / name).read_bytes())


@pytest.fixture(scope="module")
def dec3() -> InjuryReport:
    return load("Injury-Report_2026-12-03_07_30PM.pdf")


@pytest.fixture(scope="module")
def dec4() -> InjuryReport:
    return load("Injury-Report_2026-12-04_05_00PM.pdf")


@pytest.fixture(scope="module")
def dec5() -> InjuryReport:
    return load("Injury-Report_2026-12-05_06_00PM.pdf")


def team(report: InjuryReport, day: date, tricode: str) -> ReportTeam:
    (found,) = [t for t in report.on(day) if t.team == tricode]
    return found


def lines(block: ReportTeam) -> list[tuple[str, str | None]]:
    return [(e.name, e.status) for e in block.entries]


# ---- the table ---------------------------------------------------------------------------


def test_the_title_is_the_reports_own_stamp_in_eastern(dec3, dec5):
    assert dec3.issued_at == datetime(2026, 12, 3, 19, 30, tzinfo=ET)
    assert dec5.issued_at == datetime(2026, 12, 5, 18, 0, tzinfo=ET)
    assert dec5.issued_at.astimezone(timezone.utc) == datetime(2026, 12, 5, 23, 0, tzinfo=timezone.utc)


def test_a_report_lists_todays_games_and_tomorrows(dec3, dec5):
    assert dec3.game_dates == (date(2026, 12, 3), date(2026, 12, 4))
    assert [(t.away, t.home, t.team) for t in dec3.on(date(2026, 12, 4))] == [
        ("PHI", "ATL", "PHI"), ("PHI", "ATL", "ATL"), ("SAS", "DAL", "SAS"), ("SAS", "DAL", "DAL"),
    ]
    assert len(dec5.teams) == 17 and dec5.unparsed == 0


def test_every_word_of_the_five_is_read_as_it_is(dec3, dec5):
    dallas = team(dec3, date(2026, 12, 4), "DAL")
    assert lines(dallas) == [
        ("Tarik Biberovic", "out"), ("Sergio de Larrea", "out"), ("Tobi Lawal", "questionable"),
        ("Dereck Lively II", "out"), ("Caleb Martin", "doubtful"), ("Marcus Sasser", "doubtful"),
    ]
    martin = dallas.entries[4]
    assert (martin.listed_as, martin.status_text) == ("Martin, Caleb", "Doubtful")
    assert (martin.reason, martin.detail) == ("Left Ankle Sprain", "Injury/Illness - Left Ankle Sprain")
    thunder = team(dec5, date(2026, 12, 6), "OKC")
    assert lines(thunder)[:4] == [
        ("Brooks Barnhizer", "probable"), ("Nique Clifford", "probable"), ("Josh Dix", "probable"),
        ("Chet Holmgren", "out"),
    ]
    assert ("Giannis Antetokounmpo", "available") in lines(team(dec3, date(2026, 12, 3), "MIA"))
    statuses = {e.status for t in dec3.teams + dec5.teams for e in t.entries}
    assert statuses == {"out", "doubtful", "questionable", "probable", "available"}


def test_a_reason_that_wraps_around_the_players_line_stays_with_him(dec5):
    """ "Injury/Illness - Right Knee" is drawn above Cunningham's line and "Tendinopathy"
    below it, right before the next row's first reason line."""
    pistons = team(dec5, date(2026, 12, 5), "DET")
    assert [(e.name, e.reason) for e in pistons.entries] == [
        ("Cade Cunningham", "Right Knee Tendinopathy"),
        ("Jalen Duren", "Right Hamstring Strain, Left Ankle Sprain"),
        ("Isaac Jones", "Coach's Decision"),
        ("Ebuka Okorie", "Left Oblique Strain"),
        ("Ugonna Onyenso", "G League - Two-Way"),
        ("Taurean Prince", "Right Knee Arthroscopy"),
    ]
    assert pistons.entries[0].detail == "Injury/Illness - Right Knee Tendinopathy"
    assert pistons.entries[4].detail == "G League - Two-Way"       # not an injury: reason and wording agree


def test_a_team_block_runs_on_over_a_page_break(dec5):
    """Portland starts at the foot of page 1 (Holiday) and goes on at the top of page 2."""
    blazers = team(dec5, date(2026, 12, 5), "POR")
    assert lines(blazers) == [
        ("Jrue Holiday", "out"), ("Vit Krejci", "out"), ("Damian Lillard", "out"), ("Shaedon Sharpe", "out"),
        ("Robert Williams III", "available"), ("Hansen Yang", "out"),
    ]
    assert blazers.entries[0].reason == "Left Shoulder Inflammation / Soreness"


def test_names_come_out_first_name_first_with_their_suffix(dec5):
    names = {e.listed_as: e.name for t in dec5.teams for e in t.entries}
    assert names["Williams III, Robert"] == "Robert Williams III"
    assert names["Pippen Jr., Scotty"] == "Scotty Pippen Jr."
    assert names["Jackson, GG"] == "GG Jackson"
    assert names["Niederhauser, Yanic Konan"] == "Yanic Konan Niederhauser"
    assert names["Yang, Hansen"] == "Hansen Yang"                  # nba.players has "Yang Hansen"; the index matches it


def test_a_team_that_has_not_filed_is_not_submitted_and_has_no_lines(dec4, dec5):
    tomorrow = dec4.on(date(2026, 12, 5))
    assert [(t.team, t.submitted, t.entries) for t in tomorrow] == [
        ("DET", False, ()), ("MEM", False, ()), ("POR", False, ()),
    ]
    assert {t.team for t in dec5.teams if not t.submitted} == {"PHX", "MIL", "UTA", "SAC", "DEN"}
    assert team(dec5, date(2026, 12, 6), "HOU").submitted            # the other side of PHX@HOU has filed


def test_a_team_with_nobody_to_report_has_no_block_but_its_game_names_it(dec4, dec5):
    """Boston is in neither report's table: BOS@DET shows only Detroit's rows."""
    for report in (dec4, dec5):
        game = [t for t in report.on(date(2026, 12, 5)) if "BOS" in (t.away, t.home)]
        assert [(t.away, t.home, t.team) for t in game] == [("BOS", "DET", "DET")]


def test_la_and_los_angeles_are_told_apart_by_the_matchup(dec5):
    assert team(dec5, date(2026, 12, 6), "LAC").team_name == "LA Clippers"
    assert team(dec5, date(2026, 12, 6), "LAL").team_name == "Los Angeles Lakers"


@pytest.mark.parametrize("body, why", [
    (b"<?xml version='1.0'?><Error><Code>AccessDenied</Code></Error>", "not a PDF"),
    (b"", "not a PDF"),
])
def test_a_body_that_is_not_the_report_is_a_layout_error(body, why):
    with pytest.raises(ReportLayoutError, match=why):
        parse_injury_report(body)


def test_a_pdf_that_is_not_the_report_is_a_layout_error():
    blank = (b"%PDF-1.4\n1 0 obj<</Type/Catalog/Pages 2 0 R>>endobj\n"
             b"2 0 obj<</Type/Pages/Kids[3 0 R]/Count 1>>endobj\n"
             b"3 0 obj<</Type/Page/Parent 2 0 R/MediaBox[0 0 612 792]>>endobj\n"
             b"trailer<</Root 1 0 R>>\n%%EOF")
    with pytest.raises(ReportLayoutError):
        parse_injury_report(blank)


# ---- the archive's first layouts ----------------------------------------------------------


def test_the_first_reports_name_the_kind_of_absence_in_a_column_of_its_own():
    report = load("Injury-Report_2019-10-24_05PM.pdf")
    assert report.issued_at == datetime(2019, 10, 24, 17, 30, tzinfo=ET) and report.unparsed == 0
    pistons = team(report, date(2019, 10, 24), "DET")
    assert [(e.name, e.status, e.reason, e.detail) for e in pistons.entries] == [
        ("Sekou Doumbouya", "out", "Concussion Protocol", "Injury/Illness - Concussion Protocol"),
        ("Blake Griffin", "out", "Left Hamstring/Posterior Knee Soreness",
         "Injury/Illness - Left Hamstring/Posterior Knee Soreness"),
        ("Reggie Jackson", "probable", "Low Back Tightness", "Injury/Illness - Low Back Tightness"),
        ("Markieff Morris", "questionable", "Low Back Tightness/Right Hand Contusion",
         "Injury/Illness - Low Back Tightness/Right Hand Contusion"),
    ]
    # a kind that says it all has a dash for its reason
    assert team(report, date(2019, 10, 24), "ATL").entries[-1].detail == "Not With Team"
    assert not team(report, date(2019, 10, 25), "MEM").submitted


def test_the_reports_after_them_have_the_reason_ahead_of_the_status():
    report = load("Injury-Report_2019-11-18_05PM.pdf")
    assert report.issued_at == datetime(2019, 11, 18, 17, 30, tzinfo=ET) and report.unparsed == 0
    cavaliers = team(report, date(2019, 11, 18), "CLE")
    assert [(e.name, e.status, e.detail) for e in cavaliers.entries] == [
        ("Tyler Cook", "out", "G League - Two-Way"),
        ("John Henson", "out", "Injury/Illness - Right Hamstring; Strain"),
        ("Kevin Love", "out", "Injury/Illness - Low Back; Contusion"),
        ("Larry Nance Jr.", "out", "Injury/Illness - Left Thumb; Sprain"),
        ("Dylan Windler", "out", "Injury/Illness - Left Lower Leg; Stress Reaction"),
    ]


# ---- a table that is not as the league draws it ------------------------------------------

# Where each column starts on the made page, and the header that says so.
_X = {"date": 20, "time": 90, "matchup": 150, "team": 220, "player": 330, "status": 450, "reason": 520}
_HEADER = {"date": "GameDate", "time": "GameTime", "matchup": "Matchup", "team": "Team",
           "player": "PlayerName", "status": "CurrentStatus", "reason": "Reason"}


def _made_page(monkeypatch, *rows: dict[str, str]) -> None:
    """The parser's page, made by hand: a title, the header, then one table row per dict
    (column -> its cell's text), each with its rule under it."""
    from pipelines.extractors import nba_injury_report as module

    def word(text: str, x: float, top: float) -> module._Word:
        return module._Word(text, x, x + 4.0 * len(text), top, top + 8)

    words = [word("InjuryReport:12/05/2606:00PM", 20, 10)]
    words += [word(label, _X[column], 30) for column, label in _HEADER.items()]
    rules = []
    for i, row in enumerate(rows):
        top = 50 + 20 * i
        words += [word(text.replace(" ", ""), _X[column], top) for column, text in row.items()]
        rules.append(module._Rule(_X["player"], 700, top + 12))
    monkeypatch.setattr(module, "_pages", lambda pdf: [(words, rules)])


TATUM_ROW = {"date": "12/05/2026", "time": "07:00(ET)", "matchup": "BOS@NYK", "team": "Boston Celtics",
             "player": "Tatum,Jayson", "status": "Out", "reason": "Injury/Illness-RightAchilles"}


def test_a_made_page_reads_like_a_real_one(monkeypatch):
    _made_page(monkeypatch, TATUM_ROW, {"player": "Brown,Jaylen", "status": "Probable", "reason": "Rest"})
    report = parse_injury_report(b"%PDF-made")
    assert report.issued_at == datetime(2026, 12, 5, 18, 0, tzinfo=ET) and report.unparsed == 0
    [celtics] = report.teams
    assert (celtics.game_date, celtics.away, celtics.home, celtics.team) == (date(2026, 12, 5), "BOS", "NYK", "BOS")
    assert lines(celtics) == [("Jayson Tatum", "out"), ("Jaylen Brown", "probable")]


def test_a_footer_whose_count_is_a_line_of_its_own_is_no_row(monkeypatch):
    from pipelines.extractors import nba_injury_report as module

    _made_page(monkeypatch, TATUM_ROW)
    [(words, rules)] = module._pages(b"")
    footer = [module._Word("Page1of", 300, 316, 560, 568), module._Word("5", 420, 424, 563, 571)]
    monkeypatch.setattr(module, "_pages", lambda pdf: [(words + footer, rules)])
    report = parse_injury_report(b"%PDF-made")
    assert report.unparsed == 0 and lines(report.teams[0]) == [("Jayson Tatum", "out")]


def test_a_new_game_without_its_team_is_not_filed_under_the_team_above(monkeypatch):
    _made_page(monkeypatch, TATUM_ROW,
               {"matchup": "LAL@GSW", "player": "James,LeBron", "status": "Questionable"},
               {"player": "Reaves,Austin", "status": "Out"})
    report = parse_injury_report(b"%PDF-made")
    [celtics] = report.teams
    assert lines(celtics) == [("Jayson Tatum", "out")]                # neither Laker is a Celtic
    assert report.unparsed == 2


def test_a_date_that_is_no_day_costs_its_rows_not_the_report(monkeypatch):
    _made_page(monkeypatch, TATUM_ROW,
               {"date": "02/30/2026", "matchup": "LAL@GSW", "team": "Los Angeles Lakers",
                "player": "James,LeBron", "status": "Out"},
               {"player": "Reaves,Austin", "status": "Out"})
    report = parse_injury_report(b"%PDF-made")
    assert [t.team for t in report.teams] == ["BOS"] and lines(report.teams[0]) == [("Jayson Tatum", "out")]
    assert report.unparsed == 2            # the row with that date and the one under it: neither under Dec 5


def test_whatever_goes_wrong_in_the_parse_is_a_layout_error(monkeypatch):
    from pipelines.extractors import nba_injury_report as module

    def broken(pdf):
        raise RuntimeError("a page the reader choked on")

    monkeypatch.setattr(module, "_pages", broken)
    with pytest.raises(ReportLayoutError, match="could not be read: RuntimeError"):
        parse_injury_report(b"%PDF-made")


# ---- the stamp ---------------------------------------------------------------------------


@pytest.mark.parametrize("now, stamp", [
    ("2026-12-05T23:00:00+00:00", "2026-12-05_06_00PM"),
    ("2026-12-05T23:14:59+00:00", "2026-12-05_06_00PM"),
    ("2026-12-05T23:15:00+00:00", "2026-12-05_06_15PM"),
    ("2026-12-05T05:07:00+00:00", "2026-12-05_12_00AM"),     # midnight Eastern is 12, not 00
    ("2026-12-05T17:31:00+00:00", "2026-12-05_12_30PM"),     # and so is noon
    ("2026-12-06T04:59:00+00:00", "2026-12-05_11_45PM"),
    ("2026-07-01T17:20:00+00:00", "2026-07-01_01_15PM"),     # daylight time
])
def test_a_report_is_stamped_with_its_quarter_hour_in_eastern(now, stamp):
    at = datetime.fromisoformat(now)
    assert report_url(report_stamp(at)) == (
        f"https://ak-static.cms.nba.com/referee/injury/Injury-Report_{stamp}.pdf"
    )
    assert at - report_stamp(at) < timedelta(minutes=15)


def test_an_evenings_report_was_named_by_its_hour_until_there_was_one_each_quarter():
    by_hour, by_minute = "Injury-Report_2024-11-06_05PM.pdf", "Injury-Report_2024-11-06_05_30PM.pdf"
    assert [url.rsplit("/", 1)[1] for url in evening_urls(date(2024, 11, 6))] == [by_hour, by_minute]
    assert evening_urls(date(2026, 11, 6))[0].endswith("Injury-Report_2026-11-06_05_30PM.pdf")


# ---- the fetch ---------------------------------------------------------------------------


class _Response:
    def __init__(self, status: int, content: bytes = b"", headers: dict | None = None):
        self.status_code, self.content, self.headers = status, content, headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests
            raise requests.HTTPError(f"{self.status_code}")


S3_DENIED = _Response(
    403, b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>',
    {"Server": "AmazonS3", "Content-Type": "application/xml"},
)
STAMP = datetime(2026, 12, 5, 18, 0, tzinfo=ET)


def _fetch(monkeypatch, response: _Response, seen: list | None = None):
    def get(url, **kwargs):
        if seen is not None:
            seen.append((url, kwargs))
        return response
    monkeypatch.setattr("pipelines.extractors.nba_injury_report.requests.get", get)
    return NbaInjuryReportExtractor().fetch.__wrapped__(NbaInjuryReportExtractor(), report_url(STAMP))


def test_a_stamp_not_published_yet_is_none(monkeypatch):
    """S3 answers a key that is not there with 403 AccessDenied, not 404."""
    assert _fetch(monkeypatch, S3_DENIED) is None
    assert _fetch(monkeypatch, _Response(404)) is None


def test_an_evening_is_looked_for_under_both_names(monkeypatch):
    asked: list[str] = []
    monkeypatch.setattr(NbaInjuryReportExtractor, "fetch", lambda self, url: asked.append(url))
    day = date(2025, 12, 14)
    assert NbaInjuryReportExtractor().fetch_evening(day) is None and asked == list(evening_urls(day))
    monkeypatch.setattr(NbaInjuryReportExtractor, "fetch", lambda self, url: url.encode())
    assert NbaInjuryReportExtractor().fetch_evening(day) == evening_urls(day)[0].encode()


def test_a_refusal_that_is_not_s3s_is_the_source_being_down(monkeypatch):
    import requests
    with pytest.raises(requests.HTTPError):
        _fetch(monkeypatch, _Response(403, b"<html>Access Denied</html>", {"Server": "AkamaiGHost"}))


def test_the_report_goes_direct_unless_the_proxy_is_asked_for(monkeypatch):
    from core.settings import settings
    pdf = (FIXTURES / "Injury-Report_2026-12-04_05_00PM.pdf").read_bytes()
    monkeypatch.setattr(settings, "nba_api_proxy_url", "http://user:pw@proxy.example:1000")
    seen: list = []
    assert _fetch(monkeypatch, _Response(200, pdf), seen) == pdf
    assert seen[0][0].endswith("Injury-Report_2026-12-05_06_00PM.pdf") and seen[0][1]["proxies"] is None
    monkeypatch.setattr(settings, "nba_report_via_proxy", True)
    _fetch(monkeypatch, _Response(200, pdf), seen)
    assert seen[1][1]["proxies"] == {"http": "http://user:pw@proxy.example:1000",
                                     "https": "http://user:pw@proxy.example:1000"}
