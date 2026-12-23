"""
The availability pipeline's pure parts (pipelines/availability.py): when each
source is due, how each feed becomes observations, and which verdict changes
would reach the reactor. The writes are tests/integration/test_availability_writes.py.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone

import pytest

from pipelines.availability import (
    REPORT_UP_AFTER,
    Due,
    NextGame,
    PlayerIndex,
    Slate,
    SlateGame,
    StandingClaims,
    VerdictChange,
    answered_claims,
    boxscore_observations,
    due_sources,
    espn_injury_observations,
    fantasy_observations,
    newest_report,
    poll_everything,
    reaction_event,
    reaction_events,
    report_due,
    report_observations,
    report_opens,
    unmatched_names,
)
from pipelines.extractors.espn_injuries import EspnInjury
from pipelines.extractors.nba_injury_report import (
    InjuryReport,
    NbaInjuryReportExtractor,
    ReportEntry,
    ReportTeam,
    report_stamp,
    report_url,
)
from pipelines.transformers.availability import (
    ET,
    GameContext,
    Report,
    boxscore_players,
    boxscore_tipped,
    fantasy_status,
    resolve,
    team_day_words,
)

pytestmark = pytest.mark.unit

GAME_DAY = date(2026, 10, 27)   # a Tuesday
OFF_DAY = date(2026, 10, 28)
NOW = datetime(2026, 10, 27, 16, 0, tzinfo=timezone.utc)


def et(day: date, hh: int, mm: int) -> datetime:
    return datetime.combine(day, time(hh, mm), tzinfo=ET)


def slate(*tips: tuple[str, str, str, time | None], day: date = GAME_DAY) -> Slate:
    return Slate(day, tuple(
        SlateGame(game_id, home, away, datetime.combine(day, tip, tzinfo=ET) if tip else None)
        for game_id, home, away, tip in tips
    ))


NIGHT = slate(("0022600101", "NYK", "BOS", time(19, 30)), ("0022600102", "LAL", "GSW", time(22, 0)))


# ---- due rules ----------------------------------------------------------------------------


def _ticks(day: date):
    """Every tick gofer fires on an ET day: each even minute."""
    start = et(day, 0, 0)
    return [start + timedelta(minutes=m) for m in range(0, 24 * 60, 2)]


def test_an_off_day_polls_espn_injuries_every_ten_minutes_and_fantasy_hourly():
    dues = [due_sources(t, Slate(OFF_DAY)) for t in _ticks(OFF_DAY)]
    assert sum(d.espn_injuries for d in dues) == 144
    assert sum(d.espn_fantasy for d in dues) == 24
    assert not any(d.boxscore_games for d in dues)
    assert due_sources(et(OFF_DAY, 14, 10), Slate(OFF_DAY)) == Due(espn_injuries=True)
    assert not due_sources(et(OFF_DAY, 14, 2), Slate(OFF_DAY)).any


def test_a_game_day_polls_fantasy_every_fifteen_minutes_from_eleven():
    dues = {t.time(): due_sources(t, NIGHT) for t in _ticks(GAME_DAY)}
    fantasy = [at for at, d in dues.items() if d.espn_fantasy]
    assert [at for at in fantasy if at < time(11)] == [time(h, 0) for h in range(11)]
    assert [at for at in fantasy if time(11) <= at < time(12)] == [time(11, 0), time(11, 16), time(11, 30), time(11, 46)]
    assert len(fantasy) == 11 + 13 * 4


def test_espn_injuries_runs_every_tick_from_ninety_minutes_before_any_tip_until_it():
    assert not due_sources(et(GAME_DAY, 17, 58), NIGHT).espn_injuries   # 92 min before 7:30
    assert due_sources(et(GAME_DAY, 18, 0), NIGHT).espn_injuries         # the 10-minute slot anyway
    assert due_sources(et(GAME_DAY, 18, 2), NIGHT).espn_injuries
    assert due_sources(et(GAME_DAY, 19, 28), NIGHT).espn_injuries
    # Between the tips the 10:00 PM game's window has opened.
    assert due_sources(et(GAME_DAY, 20, 32), NIGHT).espn_injuries
    assert not due_sources(et(GAME_DAY, 22, 2), NIGHT).espn_injuries   # every tip has passed


def test_a_games_box_score_is_due_from_thirty_five_minutes_before_its_tip_until_it():
    assert due_sources(et(GAME_DAY, 18, 54), NIGHT).boxscore_games == ()   # 36 minutes out
    assert due_sources(et(GAME_DAY, 18, 56), NIGHT).boxscore_games == ("0022600101",)
    assert due_sources(et(GAME_DAY, 19, 28), NIGHT).boxscore_games == ("0022600101",)
    assert due_sources(et(GAME_DAY, 19, 30), NIGHT).boxscore_games == ()   # tipped: live-stats has it
    assert due_sources(et(GAME_DAY, 21, 24), NIGHT).boxscore_games == ()
    assert due_sources(et(GAME_DAY, 21, 26), NIGHT).boxscore_games == ("0022600102",)


def test_a_game_night_reads_each_box_score_on_seventeen_ticks():
    dues = [due_sources(t, NIGHT) for t in _ticks(GAME_DAY)]
    reads = Counter(g for d in dues for g in d.boxscore_games)
    assert reads == {"0022600101": 17, "0022600102": 17}   # 50 at the old 100 minutes


def test_a_game_without_a_start_time_opens_no_window():
    no_time = slate(("0022600103", "MIA", "ORL", None))
    assert due_sources(et(GAME_DAY, 18, 2), no_time) == Due()
    assert due_sources(et(GAME_DAY, 12, 16), no_time).espn_fantasy   # still a game day


def test_the_rules_hold_in_utc_across_the_dst_switch():
    # Sunday 2026-11-01: EST from 2 AM. 7:30 PM EST is 00:30Z on the 2nd; read
    # as EDT it would be 23:30Z on the 1st, and 00:00Z would be past the tip.
    day = date(2026, 11, 1)
    sunday = slate(("0022600200", "NYK", "BOS", time(19, 30)), day=day)
    assert due_sources(datetime(2026, 11, 1, 23, 50, tzinfo=timezone.utc), sunday).boxscore_games == ()
    assert due_sources(datetime(2026, 11, 2, 0, 0, tzinfo=timezone.utc), sunday).boxscore_games == ("0022600200",)
    assert due_sources(datetime(2026, 11, 2, 0, 30, tzinfo=timezone.utc), sunday).boxscore_games == ()


def test_run_polls_every_source_and_every_game_not_yet_tipped():
    late = slate(("0022600101", "NYK", "BOS", time(19, 30)), ("0022600102", "LAL", "GSW", time(22, 0)),
                 ("0022600103", "MIA", "ORL", None))
    due = poll_everything(et(GAME_DAY, 20, 0), late)
    assert (due.espn_injuries, due.espn_fantasy) == (True, True)
    assert due.boxscore_games == ("0022600102", "0022600103")


def test_due_round_trips_through_the_run_options():
    due = Due(espn_injuries=True, boxscore_games=("0022600101",))
    assert due.options() == {"sources": ["espn_injuries"], "boxscore_games": ["0022600101"]}
    assert Due.from_options(due.options()) == due
    assert Due.from_options({}) is None
    report = Due(nba_report=True)
    assert report.any and report.options() == {"sources": ["nba_report"], "boxscore_games": []}
    assert Due.from_options(report.options()) == report


# ---- the NBA's report: when it is due ------------------------------------------------------


def test_the_report_is_due_once_per_stamp_from_half_a_minute_after_it():
    """A file is up four to nine seconds after its stamp, so the tick on the quarter hour
    waits for the next one; the stamp then stays due until it has been read."""
    read_545 = et(GAME_DAY, 17, 45)
    assert not report_due(et(GAME_DAY, 17, 58), NIGHT, read_545)
    assert not report_due(et(GAME_DAY, 18, 0), NIGHT, read_545)         # 6:00's file may not be up
    assert report_due(et(GAME_DAY, 18, 2), NIGHT, read_545)
    assert report_due(et(GAME_DAY, 18, 4), NIGHT, read_545)             # still not read: still due
    assert not report_due(et(GAME_DAY, 18, 4), NIGHT, et(GAME_DAY, 18, 0))
    assert report_due(et(GAME_DAY, 18, 16), NIGHT, et(GAME_DAY, 18, 0))
    assert report_due(et(GAME_DAY, 3, 10), NIGHT, None)                 # a new process has read nothing


def test_a_day_of_ticks_reads_each_of_the_ninety_six_reports_once():
    read = et(GAME_DAY, 0, 0) - timedelta(minutes=15)          # last night's 11:45 PM
    reads = []
    for tick in _ticks(GAME_DAY):
        if report_due(tick, NIGHT, read):
            read = report_stamp(tick - REPORT_UP_AFTER)
            reads.append(tick.time())
    assert len(reads) == 96
    assert reads[:5] == [time(0, 2), time(0, 16), time(0, 32), time(0, 46), time(1, 2)]


def test_the_report_is_read_only_while_there_is_a_game_today_or_tomorrow():
    eve = Slate(OFF_DAY, (), {"NYK": NextGame(OFF_DAY + timedelta(days=1), "0022600110", "BOS")})
    idle = Slate(OFF_DAY, (), {"NYK": NextGame(OFF_DAY + timedelta(days=3), "0022600120", "BOS")})
    assert report_due(et(OFF_DAY, 18, 2), eve, None)                    # tomorrow's games are on it
    assert not report_due(et(OFF_DAY, 18, 2), idle, None)
    assert not report_due(et(OFF_DAY, 18, 2), Slate(OFF_DAY), None)     # the offseason


class _Reports:
    """The report host: which stamps are up."""

    def __init__(self, *up: datetime):
        self.up = set(up)
        self.asked: list[datetime] = []

    def fetch(self, stamp: datetime):
        self.asked.append(stamp)
        return f"pdf {stamp:%H:%M}".encode() if stamp in self.up else None


def test_the_newest_report_is_this_quarter_hours_else_the_one_before():
    six, quarter_to = et(GAME_DAY, 18, 0), et(GAME_DAY, 17, 45)
    host = _Reports(six, quarter_to)
    assert newest_report(host, et(GAME_DAY, 18, 2), quarter_to) == (six, b"pdf 18:00")
    assert newest_report(host, et(GAME_DAY, 18, 4), six) is None and host.asked == [six]   # read: no request
    late = _Reports(quarter_to)                                         # 6:00's is late
    assert newest_report(late, et(GAME_DAY, 18, 2), None) == (quarter_to, b"pdf 17:45")
    assert late.asked == [six, quarter_to]
    assert newest_report(late, et(GAME_DAY, 18, 2), quarter_to) is None                    # nothing new yet
    assert newest_report(_Reports(), et(GAME_DAY, 18, 2), None) is None


def test_the_newest_report_is_asked_of_the_leagues_host_by_its_stamp(monkeypatch):
    """The real extractor behind it, down to the address: a stand-in takes whatever it is given."""
    asked: list[str] = []
    monkeypatch.setattr(NbaInjuryReportExtractor, "get", lambda self, url: asked.append(url) or b"pdf")
    six = et(GAME_DAY, 18, 0)
    assert newest_report(NbaInjuryReportExtractor(), et(GAME_DAY, 18, 2), None) == (six, b"pdf")
    assert asked == [report_url(six)] and asked[0].startswith("https://")


# ---- the NBA's report: its lines as observations -------------------------------------------

BRUNSON, HART, ROBINSON, MCBRIDE, TATUM, YANG = 1628973, 1628404, 1629011, 1630173, 1628369, 1642905
STAMP = et(GAME_DAY, 13, 30)
REPORT_INDEX = PlayerIndex(
    by_name={"jalen brunson": BRUNSON, "josh hart": HART, "mitchell robinson": ROBINSON,
             "jayson tatum": TATUM, "yang hansen": YANG},
    team_of={BRUNSON: "NYK", HART: "NYK", ROBINSON: "NYK", MCBRIDE: "NYK", TATUM: "BOS", YANG: "NYK",
             11: "NYK", 12: "BOS"},
    namesakes={"jalen williams": (11, 12)},
)


def _line(listed_as: str, status: str | None = "out", reason: str | None = "Left Ankle Sprain") -> ReportEntry:
    last, _, first = listed_as.partition(", ")
    return ReportEntry(
        name=f"{first} {last}", listed_as=listed_as, status=status, status_text=(status or "Suspended").title(),
        reason=reason, detail=f"Injury/Illness - {reason}" if reason else None,
    )


def _block(team: str | None, *entries: ReportEntry, submitted: bool = True, game=("BOS", "NYK")) -> ReportTeam:
    return ReportTeam(game_date=GAME_DAY, away=game[0], home=game[1], team=team, team_name=team or "Somebody",
                      submitted=submitted, entries=entries)


def _observed(blocks, earlier=None, skips=None):
    return report_observations(blocks, STAMP, earlier or {}, REPORT_INDEX, NIGHT, NOW, skips if skips is not None else Counter())


def test_the_report_observes_each_listed_player_for_his_game_at_its_stamp():
    skips = Counter()
    observed = _observed([
        _block("NYK", _line("Brunson, Jalen", "doubtful"), _line("Hart, Josh", "probable", "Rest"),
               _line("Nobody, Known"), _line("Brunson, Jalen", "out")),
        _block("BOS", _line("Tatum, Jayson", "available", "Right Achilles Injury Management")),
    ], skips=skips)
    assert [(o.player_id, o.report.status, o.team, o.report.game_id) for o in observed] == [
        (BRUNSON, "doubtful", "NYK", "0022600101"), (HART, "probable", "NYK", "0022600101"),
        (TATUM, "available", "BOS", "0022600101"),
    ]
    first = observed[0].report
    assert (first.source, first.source_time, first.observed_at) == ("nba_report", STAMP, NOW)
    assert (first.reason, first.detail) == ("Left Ankle Sprain", "Injury/Illness - Left Ankle Sprain")
    assert skips == Counter({"nba_report_unmatched_player": 1})


def test_a_report_line_is_matched_by_name_and_team():
    index = REPORT_INDEX
    assert index.match_listed("Jalen Brunson", "Brunson, Jalen", "NYK") == BRUNSON
    assert index.match_listed("Jalen Brunson", "Brunson, Jalen", "DAL") == BRUNSON     # traded: the name is his alone
    # Two current players share the name: the one on the report's team.
    assert index.match_listed("Jalen Williams", "Williams, Jalen", "BOS") == 12
    assert index.match_listed("Jalen Williams", "Williams, Jalen", "MIA") is None
    # nba.players writes his family name first, as the report lists it.
    assert index.match_listed("Hansen Yang", "Yang, Hansen", "NYK") == YANG
    assert index.match_listed("Hansen Yang", "Yang, Hansen", "BOS") is None
    report = InjuryReport(STAMP, (_block("NYK", _line("Yang, Hansen"), _line("Nobody, Known")),
                                  _block(None, _line("Ghost, A"))))
    assert unmatched_names(report, index) == ["Known Nobody (NYK)"]


def test_a_player_the_report_stops_naming_is_available_once_his_teams_list_is_there():
    earlier = {ROBINSON: Report("nba_report", "questionable", NOW - timedelta(hours=2), game_id="0022600101"),
               MCBRIDE: Report("nba_report", "available", NOW - timedelta(hours=2), game_id="0022600101")}
    observed = _observed([_block("NYK", _line("Brunson, Jalen"))], earlier)
    cleared = [o for o in observed if o.report.status == "available"]
    assert [(o.player_id, o.report.source_time, o.report.game_id, o.team) for o in cleared] == [
        (ROBINSON, STAMP, "0022600101", "NYK")]                      # McBride was already available


def test_a_team_with_no_block_in_a_listed_game_has_nobody_to_report():
    """Boston has no rows under BOS@NYK: its list is empty, so Tatum is off it."""
    earlier = {TATUM: Report("nba_report", "questionable", NOW - timedelta(hours=2), game_id="0022600101")}
    observed = _observed([_block("NYK", _line("Brunson, Jalen"))], earlier)
    assert (TATUM, "available") in [(o.player_id, o.report.status) for o in observed]


def test_not_yet_submitted_or_a_game_the_report_dropped_clears_nobody():
    earlier = {TATUM: Report("nba_report", "questionable", NOW - timedelta(hours=2), game_id="0022600101"),
               ROBINSON: Report("nba_report", "out", NOW - timedelta(hours=2), game_id="0022600101")}
    pending = _observed([_block("NYK", _line("Robinson, Mitchell")), _block("BOS", submitted=False)], earlier)
    assert [o.player_id for o in pending] == [ROBINSON]
    assert _observed([], earlier) == []                               # after midnight: the date is off the report
    other_game = _observed([_block("LAL", _line("Nobody, Known"), game=("GSW", "LAL"))], earlier)
    assert other_game == []


def test_a_line_under_an_unknown_word_or_team_says_nothing_but_keeps_him_listed():
    earlier = {ROBINSON: Report("nba_report", "out", NOW - timedelta(hours=2), game_id="0022600101")}
    skips = Counter()
    observed = _observed([_block("NYK", _line("Robinson, Mitchell", status=None)),
                          _block(None, _line("Tatum, Jayson"))], earlier, skips)
    assert observed == []
    assert skips == Counter({"nba_report_unknown_status": 1, "nba_report_unknown_team": 1})


def test_a_block_whose_team_is_unknown_clears_neither_side_of_its_game():
    """The rows under a name that fits neither side are somebody's list: with
    them unread, neither Boston's nor New York's is known to be whole."""
    earlier = {TATUM: Report("nba_report", "questionable", NOW - timedelta(hours=2), game_id="0022600101"),
               ROBINSON: Report("nba_report", "out", NOW - timedelta(hours=2), game_id="0022600101")}
    skips = Counter()
    assert _observed([_block(None, _line("Somebody, Else"))], earlier, skips) == []
    assert skips == Counter({"nba_report_unknown_team": 1})
    # The other side's own block still speaks for the players it names, and clears nobody.
    observed = _observed([_block(None, _line("Somebody, Else")), _block("NYK", _line("Brunson, Jalen"))], earlier)
    assert [(o.player_id, o.report.status) for o in observed] == [(BRUNSON, "out")]


def test_a_team_nba_games_has_in_another_game_is_neither_written_nor_cleared():
    """The report lists LAL@NYK where nba.games has BOS@NYK and GSW@LAL: its
    lines are about a game we cannot name, so they are left out and counted."""
    earlier = {ROBINSON: Report("nba_report", "out", NOW - timedelta(hours=2), game_id="0022600101")}
    skips = Counter()
    observed = _observed([_block("NYK", _line("Brunson, Jalen"), game=("LAL", "NYK"))], earlier, skips)
    assert observed == []
    assert skips == Counter({"nba_report_other_game": 1})
    # A game nba.games has no row for yet is still read, with no game id to carry.
    unlisted = report_observations([_block("NYK", _line("Brunson, Jalen"))], STAMP, {}, REPORT_INDEX, slate(),
                                   NOW, Counter())
    assert [(o.player_id, o.report.status, o.report.game_id) for o in unlisted] == [(BRUNSON, "out", None)]


# ---- the NBA's report: a news claim it never repeats ---------------------------------------

NOON = et(GAME_DAY, 12, 0)
HARTS_LINE = Report("nba_report", "out", NOW, source_time=et(GAME_DAY, 11, 30), game_id="0022600101",
                    reason="Left Ankle Sprain", detail="Injury/Illness - Left Ankle Sprain")


def _claim(status: str = "out", written: datetime = NOON) -> Report:
    return Report("news_claim", status, written, source_time=written, game_id="0022600101", confidence=58)


def _answers(blocks, claims, earlier=None, lists_changed=None):
    """The report's `available` rows for players a claim named and it does not: (player, stamped)."""
    observed = report_observations(blocks, STAMP, earlier or {}, REPORT_INDEX, NIGHT, NOW, Counter(),
                                   claims=StandingClaims(claims, lists_changed or {}))
    return [(o.player_id, o.report.source_time) for o in observed if o.restates]


def test_a_claim_is_answered_once_his_teams_list_changes_and_still_leaves_him_off():
    """Noon: a note has Brunson out. 1:30 PM: the Knicks' list gains Hart and not Brunson."""
    observed = report_observations(
        [_block("NYK", _line("Hart, Josh"))], STAMP, {}, REPORT_INDEX, NIGHT, NOW, Counter(),
        claims=StandingClaims({BRUNSON: _claim()}),
    )
    answer = observed[-1]
    assert [o.player_id for o in observed] == [HART, BRUNSON]
    assert (answer.report.source, answer.report.status, answer.report.source_time) == ("nba_report", "available", STAMP)
    # His game is the claim's, and the row is written though the report "said" available before.
    assert (answer.report.game_id, answer.team, answer.restates) == ("0022600101", "NYK", True)
    # A teammate dropped from the list is the team looking at it too.
    robinson = {ROBINSON: Report("nba_report", "questionable", NOW, source_time=et(GAME_DAY, 11, 30),
                                 game_id="0022600101")}
    assert _answers([_block("NYK")], {BRUNSON: _claim()}, robinson) == [(BRUNSON, STAMP)]


def test_a_report_that_repeats_the_list_as_it_was_answers_nothing():
    """A new file every quarter hour is not the team saying anything: the Knicks' list has
    read the same since 11:30, half an hour before the note."""
    same_list = [_block("NYK", _line("Hart, Josh"))]
    claims = {BRUNSON: _claim()}
    assert _answers(same_list, claims, {HART: HARTS_LINE}, {"NYK": et(GAME_DAY, 11, 30)}) == []
    # It changed at 12:45, in a report read before this one: answered now, as of then.
    changed_since = {"NYK": et(GAME_DAY, 12, 45)}
    assert _answers(same_list, claims, {HART: HARTS_LINE}, changed_since) == [(BRUNSON, et(GAME_DAY, 12, 45))]
    # A note written after that change stands until the list changes again.
    later = {BRUNSON: _claim(written=et(GAME_DAY, 13, 0))}
    assert _answers(same_list, later, {HART: HARTS_LINE}, changed_since) == []


def test_a_claim_older_than_the_reports_listing_of_the_game_is_answered_by_any_list_without_him():
    """The report lists a date's games from midnight the day before. A note from before that
    ("out at least a week") was written with no list to be on: the first one that leaves him
    off answers it, changed or not, lines or none."""
    assert report_opens(GAME_DAY) == et(GAME_DAY - timedelta(days=1), 0, 0)
    sunday = {BRUNSON: _claim(written=et(GAME_DAY - timedelta(days=2), 20, 0))}
    assert _answers([_block("NYK", _line("Hart, Josh"))], sunday, {HART: HARTS_LINE}) == [(BRUNSON, STAMP)]
    assert _answers([_block("NYK")], sunday) == [(BRUNSON, STAMP)]
    # Half past midnight on Monday the list could have had him: only a change answers that.
    monday = {BRUNSON: _claim(written=et(GAME_DAY - timedelta(days=1), 0, 30))}
    assert _answers([_block("NYK", _line("Hart, Josh"))], monday, {HART: HARTS_LINE}) == []


def test_what_the_report_does_not_answer():
    changed = [_block("NYK", _line("Hart, Josh"))]
    # A claim that he plays: off the list is what that looks like.
    assert _answers(changed, {BRUNSON: _claim("available")}) == []
    # A player the report names: his line is its word, and the latest of the two decides.
    assert _answers([_block("NYK", _line("Brunson, Jalen", "probable"))], {BRUNSON: _claim()}) == []
    # A team whose list this report does not settle.
    assert _answers([*changed, _block("BOS", submitted=False)], {TATUM: _claim()}) == []
    assert _answers([_block("LAL", _line("Nobody, Known"), game=("GSW", "LAL"))], {BRUNSON: _claim()}) == []
    # The report has spoken about him since the claim already.
    since = {BRUNSON: Report("nba_report", "available", NOW, source_time=et(GAME_DAY, 12, 45), game_id="0022600101")}
    assert _answers(changed, {BRUNSON: _claim()}, since) == []
    # Before it, and the list has changed again: said again, which is what makes it the latest word.
    before = {BRUNSON: Report("nba_report", "available", NOW, source_time=et(GAME_DAY, 11, 0), game_id="0022600101")}
    assert _answers(changed, {BRUNSON: _claim()}, before) == [(BRUNSON, STAMP)]


def test_a_claim_written_with_no_report_in_hand_is_answered_only_by_a_change_on_record():
    """As a claim is written to the log (`record_claims`): the note may be older than the
    Knicks' last change, which the log has. With no report being read there is no list to
    hold an older note against."""
    def on_record(claims: StandingClaims):
        answers = answered_claims(claims, None, {}, REPORT_INDEX, GAME_DAY, NOW,
                                  named=set(), carried=set(claims.lists_changed), changed=set())
        return [(o.player_id, o.report.source_time) for o in answers]

    changed = {"NYK": et(GAME_DAY, 12, 45)}
    assert on_record(StandingClaims({BRUNSON: _claim()}, changed)) == [(BRUNSON, et(GAME_DAY, 12, 45))]
    assert on_record(StandingClaims({BRUNSON: _claim(written=et(GAME_DAY, 13, 0))}, changed)) == []
    assert on_record(StandingClaims({TATUM: _claim()}, changed)) == []                # Boston has no line on record
    assert on_record(StandingClaims({BRUNSON: _claim(written=et(GAME_DAY - timedelta(days=2), 20, 0))})) == []


def test_a_player_the_report_drops_is_cleared_once_not_twice():
    """Listed doubtful at 11:30, ruled out by a note at noon, off the list at 1:30: the row
    that takes him off the list is the answer."""
    listed = {BRUNSON: Report("nba_report", "doubtful", NOW, source_time=et(GAME_DAY, 11, 30), game_id="0022600101")}
    observed = report_observations([_block("NYK")], STAMP, listed, REPORT_INDEX, NIGHT, NOW, Counter(),
                                   claims=StandingClaims({BRUNSON: _claim()}))
    assert [(o.player_id, o.report.status, o.report.source_time) for o in observed] == [(BRUNSON, "available", STAMP)]


# ---- the NBA's report: a list with nobody on it ---------------------------------------------

def _cleared(blocks, last_game, earlier=None) -> list[tuple]:
    observed = report_observations(blocks, STAMP, earlier or {}, REPORT_INDEX, NIGHT, NOW, Counter(), last_game=last_game)
    return [(o.player_id, o.report.status, o.team, o.report.game_id, o.report.source_time) for o in observed]


def test_a_list_that_names_nobody_clears_who_was_listed_for_the_last_game():
    """The Celtics filed; the Knicks have no row on the report: they filed with nobody to list."""
    celtics = _block("BOS", _line("Tatum, Jayson"))
    tatum = (TATUM, "out", "BOS", "0022600101", STAMP)
    assert _cleared([celtics], {HART, TATUM}) == [tatum, (HART, "available", "NYK", "0022600101", STAMP)]
    # NOT YET SUBMITTED is not a list, and neither side of a game the report does not have has one
    assert _cleared([celtics, _block("NYK", submitted=False)], {HART}) == [tatum]
    assert _cleared([], {HART}) == []


def test_a_list_that_names_a_teammate_says_the_team_filed_without_clearing_the_rest():
    celtics = _block("BOS", _line("Tatum, Jayson"))
    robinson = Report("nba_report", "out", NOW, source_time=STAMP, game_id="0022600101")
    named = _cleared([celtics, _block("NYK", _line("Robinson, Mitchell"))], {HART})
    assert [(pid, status) for pid, status, *_ in named] == [(TATUM, "out"), (ROBINSON, "out")]
    # Off the list since: the row that took him off says it too
    named = _cleared([celtics], {HART}, {ROBINSON: robinson})
    assert [(pid, status) for pid, status, *_ in named] == [(TATUM, "out"), (ROBINSON, "available")]
    assert _cleared([celtics], {HART}, {HART: replace(robinson, status="available")}) == [
        (TATUM, "out", "BOS", "0022600101", STAMP)]


def test_with_no_claims_handed_over_the_report_reads_as_before():
    assert _observed([_block("NYK", _line("Hart, Josh"))]) == report_observations(
        [_block("NYK", _line("Hart, Josh"))], STAMP, {}, REPORT_INDEX, NIGHT, NOW, Counter(), claims=StandingClaims())


# ---- feed vocabulary -------------------------------------------------------------------------


@pytest.mark.parametrize("raw,injured,expected", [
    ("OUT", True, "out"), ("SUSPENSION", False, "out"), ("INJURY_RESERVE", True, "out"),
    ("DOUBTFUL", True, "doubtful"), ("QUESTIONABLE", True, "questionable"),
    ("DAY_TO_DAY", True, "day_to_day"), ("PROBABLE", True, "probable"), ("ACTIVE", False, "available"),
    (None, True, "out"), (None, False, "available"), ("WEIRD_NEW_WORD", True, None),
])
def test_fantasy_status(raw, injured, expected):
    assert fantasy_status(injured, raw) == expected


def _box_player(pid, status="ACTIVE", reason=None, description=None):
    entry = {"personId": pid, "status": status}
    if reason:
        entry["notPlayingReason"] = reason
    if description:
        entry["notPlayingDescription"] = description
    return entry


BOX = {
    "gameStatus": 1,
    "homeTeam": {"teamTricode": "NYK", "players": [
        _box_player(1628973),
        _box_player(1628404, "INACTIVE", "INACTIVE_INJURY", "Left Knee; Soreness"),
        _box_player(1629011, "ACTIVE", "DND_ILLNESS", "Illness"),
        _box_player(1630173, "ACTIVE", "DNP_COACH"),
        {"status": "ACTIVE"},                                   # no personId: skipped
    ]},
    "awayTeam": {"teamTricode": "BOS", "players": [_box_player(1628369, "INACTIVE", "INACTIVE_GLEAGUE_TWOWAY")]},
}


def test_box_score_players_and_why_they_sit():
    players = {p.player_id: p for p in boxscore_players(BOX)}
    assert set(players) == {1628973, 1628404, 1629011, 1630173, 1628369}
    assert (players[1628973].status, players[1628973].team) == ("active", "NYK")
    assert (players[1628404].status, players[1628404].reason, players[1628404].detail) == (
        "inactive", "INACTIVE_INJURY", "Left Knee; Soreness")
    assert players[1629011].status == "inactive"       # on the list, did not dress
    assert players[1630173].status == "active"         # a coach's DNP was available
    assert (players[1628369].status, players[1628369].team) == ("inactive", "BOS")


def test_box_score_tipped():
    assert not boxscore_tipped(BOX)
    assert boxscore_tipped({**BOX, "gameStatus": 2}) and boxscore_tipped({**BOX, "gameStatus": 3})
    assert not boxscore_tipped({})


def test_team_day_words():
    assert team_day_words("NYK") == ("New York", "Knicks")
    assert team_day_words(None) == () and team_day_words("XXX") == ()


def test_the_opponent_names_the_game_unless_the_blurb_names_another_day():
    game = GameContext(game_date=GAME_DAY, game_id="0022600101", day_words=team_day_words("BOS"))
    written = NOW - timedelta(days=1)

    def verdict(blurb):
        return resolve([Report("espn_injuries", "day_to_day", NOW, source_time=written, detail=blurb)], game).verdict

    assert verdict("Brunson won't play against Boston.") == "out"
    assert verdict("Brunson won't play Thursday against the Celtics.") == "day_to_day"
    assert verdict("Brunson won't play Tuesday or Thursday against the Celtics.") == "out"


# ---- observations ------------------------------------------------------------------------------

INDEX = PlayerIndex(
    by_espn_id={3934672: 1628973, 3133628: 1628404, 4066354: 1629011},
    by_name={"josh hart": 1628404, "mitchell robinson": 1629011},
    team_of={1628973: "NYK", 1628404: "NYK", 1629011: "NYK", 1630173: "NYK", 1628369: "BOS"},
)


def _entry(espn_id, name, status="questionable", team="NYK", **kw):
    return EspnInjury(
        item_id=f"n{espn_id}", espn_id=espn_id, name=name, team=team, status=status,
        espn_status=kw.get("espn_status", "Day-To-Day"), fantasy_status="GTD", reason=kw.get("reason", "Ankle"),
        detail=kw.get("detail"), long_comment=None, expected_return=kw.get("expected_return"),
        source_time=kw.get("source_time", NOW - timedelta(hours=3)),
    )


def _whole_list(*entries):
    """The named entries plus one per other team, so the list counts as whole."""
    others = ["ATL", "BKN", "CHA", "CHI", "CLE", "DAL", "DEN", "DET", "HOU", "IND", "LAC",
              "MEM", "MIA", "MIL", "MIN", "NOP", "OKC", "ORL", "PHI", "PHX"]
    return [*entries, *(_entry(9_000_000 + i, f"Somebody {i}", team=t) for i, t in enumerate(others))]


def test_espn_injuries_observes_each_listed_player_once_and_counts_the_unmatched():
    skips = Counter()
    entries = [_entry(3934672, "Jalen Brunson"), _entry(3934672, "Jalen Brunson"), _entry(1, "Josh Hart"),
               _entry(2, "Nobody Known")]
    observed = espn_injury_observations(entries, {}, INDEX, NOW, skips)
    assert [(o.player_id, o.report.status, o.team) for o in observed] == [
        (1628973, "questionable", "NYK"), (1628404, "questionable", "NYK")]   # Hart by name
    assert skips == Counter({"unmatched_player": 1})
    assert observed[0].report.source_time == NOW - timedelta(hours=3)


def test_a_player_the_whole_list_stops_naming_is_observed_healthy():
    earlier = {1629011: Report("espn_injuries", "out", NOW - timedelta(hours=1)),
               1630173: Report("espn_injuries", "available", NOW - timedelta(hours=1))}
    skips = Counter()
    observed = espn_injury_observations(_whole_list(_entry(3934672, "Jalen Brunson")), earlier, INDEX, NOW, skips)
    healthy = [o for o in observed if o.report.status == "available"]
    assert [(o.player_id, o.report.source_time) for o in healthy] == [(1629011, None)]   # 1630173 was already


def test_a_player_listed_under_an_unknown_word_is_still_named_and_says_nothing():
    """ESPN lists Robinson as "Suspended", a word we do not store: he is still on the
    list, so a whole list does not drop him to healthy; the entry is only counted."""
    earlier = {1629011: Report("espn_injuries", "out", NOW - timedelta(hours=1))}
    skips = Counter()
    entries = _whole_list(_entry(4066354, "Mitchell Robinson", status=None, espn_status="Suspended"))
    observed = espn_injury_observations(entries, earlier, INDEX, NOW, skips)
    assert 1629011 not in {o.player_id for o in observed}
    assert skips["espn_injuries_unknown_status"] == 1


def test_a_short_list_drops_only_players_whose_team_it_still_lists():
    earlier = {1629011: Report("espn_injuries", "out", NOW - timedelta(hours=1)),     # NYK, listed below
               1628369: Report("espn_injuries", "out", NOW - timedelta(hours=1))}     # BOS, missing
    skips = Counter()
    observed = espn_injury_observations([_entry(3934672, "Jalen Brunson")], earlier, INDEX, NOW, skips)
    assert [(o.player_id, o.report.status) for o in observed if o.report.status == "available"] == [(1629011, "available")]
    assert skips["espn_injuries_team_missing"] == 1


def test_fantasy_observes_the_hurt_and_only_a_return_for_the_healthy():
    players = {
        "jalen brunson": {"espn_id": 3934672, "injured": True, "injury_status": "DAY_TO_DAY"},
        "josh hart": {"espn_id": 3133628, "injured": False, "injury_status": "ACTIVE"},          # healthy all day
        "mitchell robinson": {"espn_id": 4066354, "injured": False, "injury_status": "ACTIVE"},  # back today
        "suspended guy": {"espn_id": 5, "injured": False, "injury_status": "SUSPENSION"},       # unmatched
        "healthy stranger": {"espn_id": 6, "injured": False, "injury_status": "ACTIVE"},        # unmatched, fine
        "odd one": {"espn_id": 7, "injured": True, "injury_status": "SOMETHING_NEW"},
    }
    earlier = {1629011: Report("espn_fantasy", "out", NOW - timedelta(hours=1))}
    skips = Counter()
    observed = fantasy_observations(players, earlier, INDEX, NOW, skips)
    assert [(o.player_id, o.report.status) for o in observed] == [(1628973, "day_to_day"), (1629011, "available")]
    assert skips == Counter({"unmatched_player": 1, "espn_fantasy_unknown_status": 1})


def test_fantasy_gives_a_suspension_its_reason():
    players = {"josh hart": {"espn_id": 3133628, "injured": False, "injury_status": "SUSPENSION"}}
    (observed,) = fantasy_observations(players, {}, INDEX, NOW, Counter())
    assert (observed.report.status, observed.report.reason) == ("out", "Suspension")


def test_before_the_tip_only_inactive_is_news():
    players = boxscore_players(BOX)
    observed = boxscore_observations("0022600101", players, False, {}, NOW)
    assert sorted((o.player_id, o.report.status) for o in observed) == [
        (1628369, "inactive"), (1628404, "inactive"), (1629011, "inactive")]
    assert all(o.report.game_id == "0022600101" and o.report.source == "nba_boxscore" for o in observed)


def test_before_the_tip_an_active_takes_back_an_inactive():
    earlier = {1628973: Report("nba_boxscore", "inactive", NOW - timedelta(minutes=10), game_id="0022600101")}
    observed = boxscore_observations("0022600101", boxscore_players(BOX), False, earlier, NOW)
    assert (1628973, "active") in {(o.player_id, o.report.status) for o in observed}


def test_from_the_tip_the_out_and_those_who_played_are_news():
    played = {"personId": 1630174, "status": "ACTIVE", "played": "1"}
    box = {**BOX, "gameStatus": 2, "homeTeam": {**BOX["homeTeam"], "players": [*BOX["homeTeam"]["players"], played]}}
    observed = boxscore_observations("0022600101", boxscore_players(box), True, {}, NOW)
    assert sorted((o.player_id, o.report.status) for o in observed) == [
        (1628369, "inactive"), (1628404, "inactive"), (1629011, "inactive"),
        (1630173, "active"),        # a coach's DNP dressed: he was available
        (1630174, "active")]
    assert {o.team for o in observed} == {"NYK", "BOS"}


def test_from_the_tip_a_listed_player_who_has_not_played_takes_back_nothing():
    # Jalen Johnson, Nov 4: ruled out, listed ACTIVE with no reason, never played.
    earlier = {1628973: Report("espn_injuries", "out", NOW - timedelta(hours=1))}
    observed = boxscore_observations("0022600101", boxscore_players({**BOX, "gameStatus": 2}), True, earlier, NOW)
    assert 1628973 not in {o.player_id for o in observed}


def test_a_hurt_player_on_the_active_list_is_out():
    box = {"gameStatus": 2, "homeTeam": {"teamTricode": "HOU", "players": [
        _box_player(203991, "ACTIVE", None, "Right Ankle Sprain"),          # Capela, Nov 4-9
        _box_player(203500, "ACTIVE", "DNP_INJURY", "Right Soleus Strain"),
        _box_player(1630173, "ACTIVE", "DNP_COACH", "Coach's Decision"),
        {"personId": 1630578, "status": "ACTIVE", "played": "0", "statistics": {"minutes": "PT00M40.00S"}},
        {"personId": 1630579, "status": "ACTIVE", "played": "1", "notPlayingDescription": "Left Knee"},
    ]}}
    players = {p.player_id: p for p in boxscore_players(box)}
    assert (players[203991].status, players[203991].detail, players[203991].played) == (
        "inactive", "Right Ankle Sprain", False)
    assert players[203500].status == "inactive"
    assert players[1630173].status == "active"         # a coach's DNP was available
    assert (players[1630578].status, players[1630578].played) == ("active", True)   # 40 seconds is played
    assert (players[1630579].status, players[1630579].played) == ("active", True)   # on the floor wins


# ---- reactions -------------------------------------------------------------------------------------


def test_reactions_are_out_doubtful_or_available_changes_for_games_not_tipped():
    def change(pid, verdict, changed=True, game_id="0022600102"):
        return VerdictChange(pid, verdict, None, "espn_injuries", game_id, changed)

    before_tips = et(GAME_DAY, 19, 45)   # the 7:30 game has tipped, the 10:00 has not
    verdicts = [
        change(1, "out"), change(2, "doubtful"), change(3, "available"),
        change(4, "questionable"),                      # not a reaction verdict
        change(5, "out", changed=False),                # re-observed, not changed
        change(6, "out", game_id="0022600101"),         # tipped
        change(7, "out", game_id=None),                 # no game today
        change(8, "out", game_id="0022699999"),         # a game we cannot place
    ]
    assert [v.player_id for v in reaction_events(verdicts, NIGHT, before_tips)] == [1, 2, 3]


def test_slate_context_names_the_opponent():
    ctx = NIGHT.context("BOS")
    assert (ctx.has_game, ctx.game_id, ctx.day_words) == (True, "0022600101", ("New York", "Knicks"))
    assert NIGHT.context("MIA").has_game is False
    box_only = NIGHT.context("MIA", game_id="0042600101")   # a playoff game nba.games does not have yet
    assert (box_only.has_game, box_only.game_id) == (True, "0042600101")


def test_an_off_days_context_carries_the_teams_next_game():
    thursday = date(2026, 12, 3)
    off = Slate(thursday, (), {"DAL": NextGame(date(2026, 12, 4), "0022600350", "SAS")})
    ctx = off.context("DAL")
    assert (ctx.has_game, ctx.game_id, ctx.game_date) == (False, None, thursday)
    assert (ctx.next_game.game_date, ctx.next_game.game_id, ctx.next_game.day_words) == (
        date(2026, 12, 4), "0022600350", ("San Antonio", "Spurs"))
    assert off.context("BOS").next_game is None and off.context(None).next_game is None
    assert NIGHT.context("BOS").next_game is None              # a game today is the game


# ---- posting reactions and emailing what they did ----------------------------------------------


WEMBY = 1641705
OUT = VerdictChange(WEMBY, "out", "questionable", "espn_injuries", "0022600102", True, reason="Left Ankle; Sprain",
                    changed_at=datetime(2026, 10, 27, 21, 30, tzinfo=timezone.utc))
BACK = VerdictChange(1630567, "available", "doubtful", "nba_report", "0022600103", True,
                     changed_at=datetime(2026, 10, 27, 20, 0, tzinfo=timezone.utc))
UNTIMED = VerdictChange(WEMBY, "doubtful", None, "nba_boxscore", "0022600102", True)


def test_the_reaction_event_holds_each_change_in_the_order_they_changed():
    keys = reaction_event(GAME_DAY, [OUT, UNTIMED, BACK])

    assert keys["players"] == [1630567, WEMBY] and keys["dates"] == ["2026-10-27"]
    assert keys["changes"] == [
        {"player_id": 1630567, "game_date": "2026-10-27", "verdict": "available", "previous_verdict": "doubtful",
         "reason": None, "source": "nba_report", "changed_at": "2026-10-27T20:00:00+00:00"},
        {"player_id": WEMBY, "game_date": "2026-10-27", "verdict": "out", "previous_verdict": "questionable",
         "reason": "Left Ankle; Sprain", "source": "espn_injuries", "changed_at": "2026-10-27T21:30:00+00:00"},
        {"player_id": WEMBY, "game_date": "2026-10-27", "verdict": "doubtful", "previous_verdict": None,
         "reason": None, "source": "nba_boxscore", "changed_at": None},
    ]


def test_no_late_scratch_records_no_event(monkeypatch):
    from pipelines import availability as module

    def never(*a, **kw):
        raise AssertionError("nothing to record")

    monkeypatch.setattr(module.db, "execute_sql", never)
    assert module.record_reactions(GAME_DAY, []) is None
