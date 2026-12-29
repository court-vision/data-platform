"""
The NBA's official injury report (docs/NEWS_AND_INJURY_PIPELINES_PLAN.md, Sources).

The league publishes every team's report as one PDF, a whole new one each
quarter hour around the clock, named for its Eastern stamp:

    https://ak-static.cms.nba.com/referee/injury/Injury-Report_2026-12-05_06_00PM.pdf

A file is up four to nine seconds after its stamp (Last-Modified on eleven of
them, Dec 3-5 2026). One that is not up yet answers 403 with S3's AccessDenied
XML, not 404. No auth; it loads from a cloud host with a browser User-Agent.

It is the only source with all five words (Out, Doubtful, Questionable,
Probable, Available), and it gives them per game: one table of today's games
and tomorrow's, in Eastern dates, rolling over at midnight (a game stays listed
after its tip until then). The columns are Game Date, Game Time, Matchup
(AWAY@HOME), Team, Player Name ("Last, First"), Current Status and Reason. A
date, a time, a matchup and a team are written once, on the first row they
cover. A team that has not filed yet has one row reading NOT YET SUBMITTED; a
team with nobody to report has no row at all. Tomorrow's games appear from
about 5 PM local the day before.

`parse_injury_report` reads the PDF by where things are drawn, not by its text
order: a long reason wraps onto lines above and below the player's own line,
so text order interleaves one row's reason with the next row's name. Each
table row is the band between two of the rules drawn under the player cells,
and each word belongs to the column whose header it starts under. It is pure
and fixture-tested against real files (tests/fixtures/nba_injury_report/). A
file whose layout it does not know (no header row, no rules) raises
`ReportLayoutError` rather than guess.

The parser uses pdfminer.six alone (pure Python) for the characters and rules.
"""

from __future__ import annotations

import io
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Any, Iterable, Optional, Sequence

import requests  # noqa: TID251 the client of the NBA's injury reports

from cv_core.resilience import NetworkError, RateLimitError, ServerError, with_retry
from core.settings import settings
from pipelines.extractors.base import BaseExtractor
from pipelines.transformers.availability import ET, TEAM_WORDS

REPORT_URL = "https://ak-static.cms.nba.com/referee/injury/Injury-Report_{stamp}.pdf"
REPORT_EVERY = timedelta(minutes=15)
EVENING = time(17, 30)               # the one report a day the league's archive has for every season
_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# The report's status words -> availability report status (all five, as they are).
STATUS_MAP: dict[str, str] = {
    "out": "out",
    "doubtful": "doubtful",
    "questionable": "questionable",
    "probable": "probable",
    "available": "available",
}
NOT_YET_SUBMITTED = "NOT YET SUBMITTED"
# The league's label in front of an injury or illness: the reason is what follows it.
_INJURY_PREFIX = re.compile(r"^Injury/Illness\s*-\s*", re.IGNORECASE)

# The header's labels with the spaces taken out, with what each column holds. The order has been
# date to team, player, status and reason since November 20, 2019. Before it the reason came ahead
# of the status, with a column for the status before (`_OPTIONAL`), and in that season's first
# weeks one for the kind of absence too.
_COLUMNS: dict[str, str] = {
    "gamedate": "date", "gametime": "time", "matchup": "matchup", "team": "team", "playername": "player",
    "currentstatus": "status", "reason": "reason",
}
_OPTIONAL: dict[str, str] = {"category": "category", "previousstatus": "previous"}
_TITLE = re.compile(r"Injury\s*Report:\s*(\d{2})/(\d{2})/(\d{2})\s*(\d{1,2}):(\d{2})\s*([AP]M)", re.IGNORECASE)
_PAGE_FOOTER = re.compile(r"^Page\s*\d+\s*of(\s*\d+)?$", re.IGNORECASE)      # the count is a line of its own in some
_GAME_DATE = re.compile(r"^(\d{2})/(\d{2})/(\d{4})$")
_MATCHUP = re.compile(r"^([A-Z]{2,3})@([A-Z]{2,3})$")

# Characters this close in height are on one line of text (lines are 7 points apart).
_LINE_TOLERANCE = 2.0
# A gap wider than this between two characters is a space (the PDF draws none:
# a space in its 10-point face is 2.3 points, letters of one word touch).
_WORD_GAP = 1.0
# A word starts under its column's header, a point to the right of it.
_COLUMN_SLACK = 3.0
# A drawn line no taller than this, and at least this wide, is a row rule.
_RULE_HEIGHT = 1.5
_RULE_MIN_WIDTH = 20.0


class ReportLayoutError(ValueError):
    """The PDF is not laid out as the injury report this parser knows."""


@dataclass(frozen=True)
class ReportEntry:
    """One player line."""

    name: str                        # "Cade Cunningham": first name first, as nba.players has it
    listed_as: str                   # "Cunningham, Cade", as the report wrote it
    status: Optional[str]            # out | doubtful | questionable | probable | available; None for a word STATUS_MAP lacks
    status_text: str                 # the word as the report wrote it
    reason: Optional[str]            # "Right Knee Tendinopathy", "G League - Two-Way", "Rest"
    detail: Optional[str]            # the whole reason cell: "Injury/Illness - Right Knee Tendinopathy"


@dataclass(frozen=True)
class ReportTeam:
    """One team's block for one game."""

    game_date: date
    away: str                        # NBA tricodes, from the matchup cell
    home: str
    team: Optional[str]              # NBA tricode; None when the team name is neither side of the matchup
    team_name: str                   # "Detroit Pistons", as written
    submitted: bool                  # False for NOT YET SUBMITTED
    entries: tuple[ReportEntry, ...] = ()


@dataclass(frozen=True)
class InjuryReport:
    issued_at: datetime              # the report's own stamp (its title), aware, Eastern
    teams: tuple[ReportTeam, ...]
    unparsed: int = 0                # table rows that held text and made no sense

    @property
    def game_dates(self) -> tuple[date, ...]:
        return tuple(sorted({t.game_date for t in self.teams}))

    def on(self, game_date: date) -> tuple[ReportTeam, ...]:
        return tuple(t for t in self.teams if t.game_date == game_date)


# ---- the stamp ---------------------------------------------------------------------------


def report_stamp(now: datetime) -> datetime:
    """The newest report stamp at `now`: the quarter hour it is in, Eastern."""
    now_et = now.astimezone(ET)
    return now_et.replace(minute=now_et.minute - now_et.minute % 15, second=0, microsecond=0)


def report_url(stamp: datetime) -> str:
    """Where the report stamped `stamp` is published (Injury-Report_2026-12-05_06_00PM.pdf)."""
    return REPORT_URL.format(stamp=stamp.astimezone(ET).strftime("%Y-%m-%d_%I_%M%p"))


def evening_urls(day: date) -> tuple[str, str]:
    """Where a day's 5:30 PM ET report may be, the likelier first. It was named by its hour alone
    (Injury-Report_2024-11-06_05PM.pdf, stamped 5:30 inside) until there was one each quarter hour,
    from December 2025."""
    stamp = datetime.combine(day, EVENING, tzinfo=ET)
    by_hour = REPORT_URL.format(stamp=stamp.strftime("%Y-%m-%d_%I%p"))
    return (by_hour, report_url(stamp)) if day < date(2025, 12, 15) else (report_url(stamp), by_hour)


# ---- the page, as words and rules --------------------------------------------------------


@dataclass(frozen=True)
class _Word:
    text: str
    x0: float
    x1: float
    top: float                       # from the top of the page, like reading order
    bottom: float

    @property
    def middle(self) -> float:
        return (self.top + self.bottom) / 2


@dataclass(frozen=True)
class _Rule:
    x0: float
    x1: float
    y: float                         # from the top of the page


def _pages(pdf: bytes) -> list[tuple[list[_Word], list[_Rule]]]:
    """Each page's words and horizontal rules, top to bottom. The only part that knows pdfminer."""
    from pdfminer.converter import PDFPageAggregator
    from pdfminer.layout import LTChar, LTCurve
    from pdfminer.pdfinterp import PDFPageInterpreter, PDFResourceManager
    from pdfminer.pdfpage import PDFPage
    from pdfminer.pdfparser import PDFSyntaxError
    from pdfminer.psexceptions import PSException

    out: list[tuple[list[_Word], list[_Rule]]] = []
    try:
        resources = PDFResourceManager()
        # No layout analysis (laparams=None): each page's children are its characters and drawings.
        device = PDFPageAggregator(resources, laparams=None)
        interpreter = PDFPageInterpreter(resources, device)
        for raw in PDFPage.get_pages(io.BytesIO(pdf)):
            interpreter.process_page(raw)
            page = device.get_result()
            chars: list[_Word] = []
            rules: list[_Rule] = []
            for item in page:
                if isinstance(item, LTChar):
                    text = item.get_text()
                    if text.strip():
                        chars.append(_Word(text, item.x0, item.x1, page.height - item.y1, page.height - item.y0))
                elif isinstance(item, LTCurve):  # LTLine and LTRect are curves
                    if item.height <= _RULE_HEIGHT and item.width >= _RULE_MIN_WIDTH:
                        rules.append(_Rule(item.x0, item.x1, page.height - (item.y0 + item.y1) / 2))
            out.append((_words(chars), sorted(rules, key=lambda r: r.y)))
    except (PDFSyntaxError, PSException) as exc:
        raise ReportLayoutError(f"not a readable PDF: {type(exc).__name__}: {exc}") from exc
    return out


def _words(chars: Sequence[_Word]) -> list[_Word]:
    """Characters joined into words: same line, no gap between them."""
    words: list[_Word] = []
    for line in _lines(chars):
        run: list[_Word] = []
        for char in line:
            if run and char.x0 - run[-1].x1 > _WORD_GAP:
                words.append(_joined(run))
                run = []
            run.append(char)
        if run:
            words.append(_joined(run))
    return words


def _lines(items: Iterable[_Word]) -> list[list[_Word]]:
    """Items grouped into lines of text, top to bottom, each left to right."""
    lines: list[list[_Word]] = []
    for item in sorted(items, key=lambda w: (w.top, w.x0)):
        if lines and abs(item.top - lines[-1][0].top) <= _LINE_TOLERANCE:
            lines[-1].append(item)
        else:
            lines.append([item])
    return [sorted(line, key=lambda w: w.x0) for line in lines]


def _joined(run: Sequence[_Word]) -> _Word:
    return _Word(
        "".join(c.text for c in run), run[0].x0, run[-1].x1,
        min(c.top for c in run), max(c.bottom for c in run),
    )


def _text(words: Iterable[_Word]) -> str:
    """Words as text in reading order: line by line, left to right."""
    return " ".join(" ".join(w.text for w in line) for line in _lines(words))


# ---- the table ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Table:
    """The columns of a report, left to right, and where each starts."""

    columns: tuple[str, ...]
    starts: tuple[float, ...]

    def column(self, word: _Word) -> str:
        """The column a word is in: the last one starting at or left of it."""
        found = 0
        for i, start in enumerate(self.starts):
            if word.x0 >= start - _COLUMN_SLACK:
                found = i
        return self.columns[found]

    @property
    def player(self) -> tuple[float, float]:
        """Where the player column starts and ends."""
        at = self.columns.index("player")
        return self.starts[at], self.starts[at + 1]


def _header(line: Sequence[_Word]) -> Optional[_Table]:
    """The table a header line sets out; None when `line` is no header.

    The labels are found in the line's letters run together, so it does not
    matter whether "Game Date" came out as one word or two."""
    letters = [(ch, w.x0 + (w.x1 - w.x0) * i / len(w.text)) for w in line for i, ch in enumerate(w.text)]
    joined = "".join(ch for ch, _ in letters).lower()
    if not all(label in joined for label in _COLUMNS):
        return None
    found = sorted((joined.index(label), name) for label, name in {**_COLUMNS, **_OPTIONAL}.items() if label in joined)
    return _Table(tuple(name for _at, name in found), tuple(letters[at][1] for at, _name in found))


def _issued_at(first_page: Sequence[_Word]) -> datetime:
    for line in _lines(first_page):
        match = _TITLE.search(" ".join(w.text for w in line))
        if match:
            month, day, year, hour, minute, half = match.groups()
            hour24 = int(hour) % 12 + (12 if half.upper() == "PM" else 0)
            try:
                return datetime(2000 + int(year), int(month), int(day), hour24, int(minute), tzinfo=ET)
            except ValueError as exc:
                raise ReportLayoutError(f"the title's stamp is not a time: {match.group(0)!r}") from exc
    raise ReportLayoutError("no 'Injury Report: MM/DD/YY HH:MM AM' title")


def _game_date(cell: str) -> Optional[date]:
    """A Game Date cell (MM/DD/YYYY) as a date, or None when it is not one."""
    match = _GAME_DATE.match(cell)
    if not match:
        return None
    try:
        return date(int(match.group(3)), int(match.group(1)), int(match.group(2)))
    except ValueError:               # 02/30/2026 fits the pattern and is no day
        return None


def _team_tricode(team_name: str, away: str, home: str) -> Optional[str]:
    """Which side of the matchup `team_name` is: the one whose nickname it carries."""
    for tricode in (away, home):
        nickname = TEAM_WORDS.get(tricode, ())[1:2]
        if nickname and nickname[0].lower() in team_name.lower():
            return tricode
    return None


def _name(listed_as: str) -> str:
    """ "Williams III, Robert" -> "Robert Williams III"; a name with no comma stays as it is."""
    last, comma, first = listed_as.partition(",")
    return f"{first.strip()} {last.strip()}" if comma and first.strip() else listed_as.strip()


def _entry(player: str, status: str, reason: str) -> ReportEntry:
    if not re.search(r"\w", reason):
        reason = ""                      # an empty cell, or a lone dash
    detail = reason or None
    return ReportEntry(
        name=_name(player),
        listed_as=player,
        status=STATUS_MAP.get(status.strip().lower()),
        status_text=status,
        reason=(_INJURY_PREFIX.sub("", reason).strip() or None) if reason else None,
        detail=detail,
    )


def parse_injury_report(pdf: bytes) -> InjuryReport:
    """The report as team blocks, each with its player lines.

    Raises `ReportLayoutError`, and nothing else, for a file that is not the
    report or is laid out in a way this does not know: the caller reads other
    sources in the same run, and one odd file must cost only itself. A row that
    holds text and fits nothing (a player with no game above him, a date that
    is not a date) is counted in `unparsed` and left out.
    """
    try:
        return _parse(pdf)
    except ReportLayoutError:
        raise
    except Exception as exc:
        raise ReportLayoutError(f"could not be read: {type(exc).__name__}: {exc}") from exc


def _parse(pdf: bytes) -> InjuryReport:
    if not pdf.startswith(b"%PDF"):
        raise ReportLayoutError("not a PDF")
    pages = _pages(pdf)
    if not pages:
        raise ReportLayoutError("the PDF has no pages")
    issued_at = _issued_at(pages[0][0])

    table: Optional[_Table] = None
    blocks: list[dict[str, Any]] = []       # team blocks in order, entries filled as rows come
    # The block the next player row belongs to. A row that starts a new game (a date
    # or a matchup of its own) without a team of its own ends it, so that game's
    # players are never filed under the team above; a page break does not.
    active: Optional[dict[str, Any]] = None
    game_date: Optional[date] = None
    matchup: Optional[tuple[str, str]] = None
    unparsed = 0

    for words, rules in pages:
        body_from = 0.0
        for line in _lines(words):
            text = " ".join(w.text for w in line)
            if _TITLE.search(text):
                body_from = max(body_from, max(w.bottom for w in line))
            elif (found := _header(line)) is not None:       # once, or at the top of every page
                table = table or found
                body_from = max(body_from, max(w.bottom for w in line))
        if table is None:
            raise ReportLayoutError("no header row (Game Date ... Reason)")
        footer = min((line[0].top for line in _lines(words) if _PAGE_FOOTER.match(" ".join(w.text for w in line))),
                     default=float("inf"))
        body = [w for w in words if body_from <= w.top < footer - _LINE_TOLERANCE]
        if not body:
            continue
        # Row rules: the ones drawn under the player cells.
        player_from, player_to = table.player
        edges = sorted({round(r.y, 1) for r in rules if r.x0 < player_to - 1 and r.x1 > player_from + 1})
        if not edges:
            raise ReportLayoutError("no row rules under the player column")
        rows: dict[int, dict[str, list[_Word]]] = {}
        for word in body:
            band = sum(1 for y in edges if y < word.middle)
            rows.setdefault(band, {}).setdefault(table.column(word), []).append(word)

        for band in sorted(rows):
            cells = {name: _text(found) for name, found in rows[band].items()}
            if "date" in cells:
                active = matchup = None            # a new date's games: nothing above carries over
                game_date = _game_date(cells["date"])
                if game_date is None:
                    unparsed += 1
                    continue
            if "matchup" in cells:
                active = None
                match = _MATCHUP.match(cells["matchup"].replace(" ", ""))
                if not match:
                    unparsed += 1
                    matchup = None
                    continue
                matchup = (match.group(1), match.group(2))
            if "team" in cells:
                if game_date is None or matchup is None:
                    unparsed += 1
                    active = None
                    continue
                active = {
                    "game_date": game_date, "away": matchup[0], "home": matchup[1],
                    "team": _team_tricode(cells["team"], *matchup), "team_name": cells["team"],
                    "submitted": True, "entries": [],
                }
                blocks.append(active)
            player, status, reason = cells.get("player", ""), cells.get("status", ""), cells.get("reason", "")
            if "category" in cells:                # "Injury/Illness", then "Left Knee; Sprain" or a dash
                reason = " - ".join(part for part in (cells["category"], reason) if re.search(r"\w", part))
            if not (player or status or reason):
                continue
            if active is None:
                unparsed += 1
                continue
            block = active
            if not player and not status and reason.upper() == NOT_YET_SUBMITTED:
                block["submitted"] = False
            elif player and status:
                block["entries"].append(_entry(player, status, reason))
            elif reason and not player and not status and block["entries"] and "team" not in cells:
                # A reason cell carried over a page break: the rest of the row above.
                last: ReportEntry = block["entries"][-1]
                block["entries"][-1] = _entry(last.listed_as, last.status_text, f"{last.detail or ''} {reason}".strip())
            else:
                unparsed += 1

    return InjuryReport(
        issued_at=issued_at,
        teams=tuple(ReportTeam(
            game_date=b["game_date"], away=b["away"], home=b["home"], team=b["team"],
            team_name=b["team_name"], submitted=b["submitted"], entries=tuple(b["entries"]),
        ) for b in blocks),
        unparsed=unparsed,
    )


# ---- fetching ----------------------------------------------------------------------------


def report_proxies() -> Optional[dict[str, str]]:
    """The proxy for the report (`requests` form), or None to go direct (the default).

    The file loads from a cloud host as it is. Should the service's egress be
    refused the way ESPN's injury list was (2026-12-02), settings.nba_report_via_proxy
    sends it through the residential proxy the NBA calls use: about 90 KB a
    report, 96 reports a day.
    """
    url = settings.nba_api_proxy_url
    if not url or not settings.nba_report_via_proxy:
        return None
    return {"http": url, "https": url}


class NbaInjuryReportExtractor(BaseExtractor):
    """Fetches one stamp's report."""

    def __init__(self):
        super().__init__("nba_injury_report")

    def extract(self, stamp: Optional[datetime] = None, **kwargs: Any) -> Optional[InjuryReport]:
        """The report stamped `stamp` (default: the newest stamp), or None when it is not up yet."""
        pdf = self.fetch(stamp or report_stamp(datetime.now(ET)))
        return None if pdf is None else parse_injury_report(pdf)

    def fetch(self, stamp: datetime) -> Optional[bytes]:
        """The report stamped `stamp`, or None when it is not up."""
        return self.get(report_url(stamp))

    def fetch_evening(self, day: date) -> Optional[bytes]:
        """A past day's 5:30 PM ET report, or None when the league published none."""
        for url in evening_urls(day):
            pdf = self.get(url)
            if pdf is not None:
                return pdf
        return None

    @staticmethod
    def read(pdf: bytes) -> InjuryReport:
        return parse_injury_report(pdf)

    @with_retry(
        max_attempts=settings.retry_max_attempts,
        base_delay=settings.retry_base_delay,
        max_delay=settings.retry_max_delay,
    )
    def get(self, url: str) -> Optional[bytes]:
        """The PDF's bytes; None when nothing is published there (S3's AccessDenied).

        Any other refusal raises: a 403 that is not S3's is the host turning the
        service away, and the pipeline counts that as the source being down.
        """
        self.log.debug("request_start", endpoint=url)
        try:
            response = requests.get(
                url,
                headers={"User-Agent": _USER_AGENT, "Accept": "application/pdf"},
                timeout=settings.http_timeout,
                proxies=report_proxies(),
            )
        except requests.exceptions.Timeout:
            raise NetworkError("NBA injury report request timed out")
        except requests.exceptions.ConnectionError:
            raise NetworkError("NBA injury report connection failed")
        if response.status_code in (403, 404) and _not_published(response):
            return None
        if response.status_code == 429:
            raise RateLimitError("NBA injury report rate limited", retry_after=60)
        if response.status_code >= 500:
            raise ServerError("NBA injury report server error", status_code=response.status_code)
        response.raise_for_status()
        self.log.info("request_complete", endpoint=url, bytes=len(response.content),
                      via_proxy=report_proxies() is not None)
        return response.content


def _not_published(response: requests.Response) -> bool:
    """S3's answer for a key that does not exist: 404, or 403 AccessDenied as XML."""
    if response.status_code == 404:
        return True
    return "AmazonS3" in response.headers.get("Server", "") and b"<Code>AccessDenied</Code>" in response.content
