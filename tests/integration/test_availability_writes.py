"""
The availability pipeline against Postgres (pipelines/availability.py): what a
tick writes to nba.availability_reports and nba.player_availability, what a
quiet one leaves alone, live-stats' hand-off of its box scores, and the copy
into nba.player_injuries.

The extractors are faked; everything under them runs for real, one tick at a
time under freeze_time. GAME_DAY is a Tuesday with Knicks-Celtics at 7:30 PM ET
(23:30 UTC) and Lakers-Warriors at 10. The NBA's report is a made one, or a
real file from tests/fixtures/nba_injury_report/ read by the real parser.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import NamedTuple, Optional, Union
from unittest.mock import patch

import psycopg2
import pytest
from freezegun import freeze_time

from core.locks import NAMESPACE, lock_key
from core.settings import settings
from db.base import db
from cv_core.db.models.nba.availability import AvailabilityReport, PlayerAvailability
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_injuries import PlayerInjury
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from pipelines.availability import (
    WRITE_LOCK,
    AvailabilityPipeline,
    Observation,
    mark_report_read,
    record_boxscore,
    record_claims,
    report_read,
    write_injuries_compat,
    write_transaction,
)
from pipelines.extractors.espn_injuries import EspnInjury
from pipelines.extractors.nba_injury_report import (
    InjuryReport,
    ReportEntry,
    ReportLayoutError,
    ReportTeam,
    parse_injury_report,
)
from pipelines.transformers.availability import ET, Report
from pipelines.live_game_stats import LiveGameStatsPipeline
from pipelines.transformers import normalize_name
from schemas.common import ApiStatus
from schemas.pipeline import PipelineResult

pytestmark = pytest.mark.integration

GAME_DAY = date(2026, 10, 27)
KNICKS_CELTICS = "0022600101"
LAKERS_WARRIORS = "0022600102"

BRUNSON, HART, TATUM, JAMES, CURRY = 1628973, 1628404, 1628369, 2544, 201939
PLAYERS = {
    BRUNSON: ("Jalen Brunson", 3934672, "NYK"),
    HART: ("Josh Hart", 3062679, "NYK"),
    TATUM: ("Jayson Tatum", 4065648, "BOS"),
    JAMES: ("LeBron James", 1966, "LAL"),
    CURRY: ("Stephen Curry", 3975, "GSW"),
}
BOTH_ESPN = ("espn_injuries", "espn_fantasy")
REPORT = ("nba_report",)
REPORT_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nba_injury_report"


def _utc(at: str) -> datetime:
    return datetime.fromisoformat(at).replace(tzinfo=timezone.utc)


def _game(game_id: str, day: date, home: str, away: str, tip: time) -> None:
    Game.create(game_id=game_id, game_date=day, season="2026-27", home_team=home, away_team=away, start_time_et=tip)


@pytest.fixture
def night(integration_db, late_scratches):
    for pid, (name, espn_id, team) in PLAYERS.items():
        Player.create(id=pid, name=name, name_normalized=name.lower().strip(), espn_id=espn_id)
        PlayerProfile.create(player=pid, team=team, to_year=None)
    _game(KNICKS_CELTICS, GAME_DAY, "NYK", "BOS", time(19, 30))
    _game(LAKERS_WARRIORS, GAME_DAY, "LAL", "GSW", time(22, 0))
    mark_report_read(None)       # a new process: no report read yet
    return Feeds(late_scratches)


class Tick(NamedTuple):
    result: PipelineResult
    skips: dict[str, int]
    failures: dict[str, int]


class Feeds:
    """ESPN and the NBA as the pipeline sees them; `tick` runs one poll of the given sources."""

    def __init__(self, late_scratches):
        self.injuries: list[EspnInjury] = []
        self.fantasy: dict[str, dict] = {}
        self.boxes: dict[str, dict] = {}
        self.down: set[str] = set()
        # The NBA's newest report: a made one, a real file's bytes, or None when none is up.
        self.report: Union[InjuryReport, bytes, None] = None
        self.report_requests: list[datetime] = []
        self._late_scratches = late_scratches
        self.reactions: list[tuple[int, date, str]] = []

    def hear(self, at: str) -> list[tuple[int, date, str]]:
        """What the late-scratch swap would hear of now, kept in `reactions` too."""
        new = [(s.player_id, s.game_date, s.verdict) for s in self._late_scratches(at)]
        self.reactions += new
        return new

    def tick(self, at: str, sources=BOTH_ESPN, boxscore_games: tuple[str, ...] = ()) -> Tick:
        """One poll, and what the source's look passes on after it."""
        pipeline = AvailabilityPipeline()
        pipeline.injuries_extractor.extract = self._feed("espn_injuries", lambda: (list(self.injuries), 0))
        pipeline.espn_extractor.get_player_data = self._feed("espn_fantasy", lambda: dict(self.fantasy))
        pipeline.nba_extractor.get_live_box_score = self._feed("nba_boxscore", self.boxes.get)
        pipeline.report_extractor.fetch = self._feed("nba_report", self._report_pdf)
        seen = []
        pipeline.after_execute = seen.append
        with freeze_time(at), patch("pipelines.availability.parse_injury_report", self._parse):
            result = pipeline._run_sync(
                options={"sources": list(sources), "boxscore_games": list(boxscore_games)},
            )
        assert result.status == ApiStatus.SUCCESS, result.error
        self.hear(at)
        ctx = seen[0]
        return Tick(result, dict(ctx.skip_reasons), dict(ctx.failure_reasons))

    def _report_pdf(self, stamp: datetime) -> Optional[bytes]:
        self.report_requests.append(stamp)
        if self.report is None:
            return None
        return self.report if isinstance(self.report, bytes) else b"%PDF a made report"

    def _parse(self, pdf: bytes) -> InjuryReport:
        return self.report if isinstance(self.report, InjuryReport) else parse_injury_report(pdf)

    def _feed(self, source: str, read):
        def call(*args):
            if source in self.down:
                raise ConnectionError(f"{source} is down")
            return read(*args)
        return call


def listed(pid: int, status: str = "out", *, reason: str = "Knee", detail: Optional[str] = None,
           written: str = "2026-10-27T14:00:00", returns: Optional[date] = None) -> EspnInjury:
    """An entry on ESPN's injury list."""
    name, espn_id, team = PLAYERS[pid]
    return EspnInjury(
        item_id=f"note-{pid}", espn_id=espn_id, name=name, team=team, status=status,
        espn_status="Out" if status == "out" else "Day-To-Day", fantasy_status=None,
        reason=reason, detail=detail or f"{name} ({reason.lower()}) is {'out' if status == 'out' else 'day-to-day'}.",
        long_comment=None,
        expected_return=returns, source_time=_utc(written),
    )


def line(pid: int, status: str = "out", reason: str = "Left Ankle Sprain") -> ReportEntry:
    """A player's line on the NBA's report."""
    first, family = PLAYERS[pid][0].split(" ", 1)
    return ReportEntry(
        name=f"{first} {family}", listed_as=f"{family}, {first}", status=status, status_text=status.title(),
        reason=reason, detail=f"Injury/Illness - {reason}",
    )


def filed(team: str, *lines: ReportEntry, game=("BOS", "NYK"), day: date = GAME_DAY, submitted: bool = True) -> ReportTeam:
    """A team's block on the NBA's report: its lines, or NOT YET SUBMITTED."""
    return ReportTeam(game_date=day, away=game[0], home=game[1], team=team, team_name=team,
                      submitted=submitted, entries=lines)


def nba_report(stamp: str, *teams: ReportTeam) -> InjuryReport:
    """The NBA's report with this Eastern stamp ("2026-10-27T13:30")."""
    return InjuryReport(datetime.fromisoformat(stamp).replace(tzinfo=ET), teams)


def fantasy(**statuses: str) -> dict[str, dict]:
    """ESPN fantasy's player data, by last name: OUT, DAY_TO_DAY, ACTIVE, ..."""
    out = {}
    for pid, (name, espn_id, _) in PLAYERS.items():
        status = statuses.get(name.split()[-1].lower())
        if status:
            out[normalize_name(name)] = {
                "espn_id": espn_id, "rost_pct": 90.0, "injured": status != "ACTIVE", "injury_status": status,
            }
    return out


def box(game_status: int, home: list[dict], away: list[dict] = (), *, teams=("NYK", "BOS")) -> dict:
    """A cdn.nba.com live box score."""
    return {
        "gameStatus": game_status,
        "homeTeam": {"teamTricode": teams[0], "players": list(home)},
        "awayTeam": {"teamTricode": teams[1], "players": list(away)},
    }


def on_box(pid: int, status: str = "ACTIVE", reason: Optional[str] = None,
           description: Optional[str] = None, points: int = 0) -> dict:
    name = PLAYERS[pid][0] if pid in PLAYERS else "Unknown Player"
    first, family = name.split(" ", 1)
    entry = {
        "personId": pid, "status": status, "firstName": first, "familyName": family,
        "statistics": {"minutes": "PT20M00.00S" if status == "ACTIVE" and not reason else "PT00M00.00S",
                       "minutesCalculated": "PT20M", "points": points},
    }
    if reason:
        entry["notPlayingReason"] = reason
    if description:
        entry["notPlayingDescription"] = description
    return entry


def claim(pid: int, status: str, written: str, *, read: Optional[str] = None, day: date = GAME_DAY,
          game_id: Optional[str] = KNICKS_CELTICS, note: str = "A beat writer's note") -> None:
    """A news claim as the news-claims pipeline hands it over: a note `written` (UTC) and `read`
    then, or later."""
    at = _utc(read or written)
    with freeze_time(at):
        record_claims(day, [Observation(
            pid,
            Report(source="news_claim", status=status, observed_at=at, source_time=_utc(written), game_id=game_id,
                   detail=note, confidence=58),
            team=PLAYERS[pid][2],
        )], now=at, run_id=None)


def reports(pid: Optional[int] = None) -> list[tuple]:
    q = AvailabilityReport.select().order_by(AvailabilityReport.id)
    if pid is not None:
        q = q.where(AvailabilityReport.player == pid)
    return [(r.player_id, r.source, r.status) for r in q]


def verdict(pid: int, day: date = GAME_DAY) -> Optional[PlayerAvailability]:
    return PlayerAvailability.get_or_none((PlayerAvailability.player == pid) & (PlayerAvailability.game_date == day))


def aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def injury_rows(day: date = GAME_DAY) -> dict[int, tuple]:
    return {
        row.player_id: (row.status, row.injury_type, row.injury_detail)
        for row in PlayerInjury.select().where(PlayerInjury.report_date == day)
    }


# ---- the log and the verdicts ---------------------------------------------------------


def test_a_tick_logs_what_the_feeds_say_and_a_quiet_one_writes_nothing(night):
    night.injuries = [
        listed(BRUNSON, "out", detail="Brunson (knee) will not play Tuesday against Boston."),
        listed(TATUM, "day_to_day", reason="Ankle",
               detail="Tatum (ankle) is questionable for Tuesday's game against New York."),
    ]
    night.fantasy = fantasy(brunson="OUT", tatum="DAY_TO_DAY", hart="ACTIVE", curry="ACTIVE")

    first = night.tick("2026-10-27T16:00:00")  # noon ET

    assert first.result.records_processed == 4
    assert sorted(reports()) == sorted([
        (BRUNSON, "espn_injuries", "out"), (TATUM, "espn_injuries", "day_to_day"),
        (BRUNSON, "espn_fantasy", "out"), (TATUM, "espn_fantasy", "day_to_day"),
    ])
    brunson, tatum = verdict(BRUNSON), verdict(TATUM)
    assert (brunson.verdict, brunson.decided_by, brunson.game_id, brunson.final) == (
        "out", "espn_injuries", KNICKS_CELTICS, False)
    assert (brunson.reason, brunson.detail, brunson.confidence) == (
        "Knee", "Brunson (knee) will not play Tuesday against Boston.", 80)
    assert (tatum.verdict, tatum.game_id) == ("questionable", KNICKS_CELTICS)   # the blurb's word for the game
    assert verdict(HART) is None and verdict(CURRY) is None  # healthy and never listed: no row
    # Brunson going out is what the late-scratch swap would hear; questionable is not (decision 8).
    assert first.skips == {} and night.reactions == [(BRUNSON, GAME_DAY, "out")]

    rows = {pid: (aware(verdict(pid).changed_at), aware(verdict(pid).updated_at)) for pid in (BRUNSON, TATUM)}
    quiet = night.tick("2026-10-27T16:10:00")

    assert (quiet.result.records_processed, quiet.skips) == (0, {})
    assert len(reports()) == 4
    assert {pid: (aware(verdict(pid).changed_at), aware(verdict(pid).updated_at)) for pid in (BRUNSON, TATUM)} == rows


def test_a_player_espn_stops_naming_is_available_again(night):
    night.injuries = [listed(BRUNSON), listed(HART, "day_to_day", reason="Hamstring"),
                      listed(TATUM, reason="Ankle")]
    night.fantasy = fantasy(brunson="OUT")
    night.tick("2026-10-27T16:00:00")

    # Brunson is off ESPN's list and healthy on fantasy. Hart keeps the Knicks on
    # a list this short; the Celtics are off it, so Tatum's absence proves nothing.
    night.injuries = [listed(HART, "day_to_day", reason="Hamstring")]
    night.fantasy = fantasy(brunson="ACTIVE")
    tick = night.tick("2026-10-27T17:00:00")

    assert tick.result.records_processed == 2
    assert reports(BRUNSON)[-2:] == [(BRUNSON, "espn_injuries", "available"), (BRUNSON, "espn_fantasy", "available")]
    row = verdict(BRUNSON)
    assert (row.verdict, row.previous_verdict, row.decided_by) == ("available", "out", "espn_injuries")
    assert aware(row.changed_at) == _utc("2026-10-27T17:00:00")
    assert verdict(TATUM).verdict == "out"
    assert tick.skips == {"espn_injuries_team_missing": 1}


def test_a_new_note_is_logged_but_moves_changed_at_only_when_it_moves_the_verdict(night):
    note = "Hart (hamstring) is questionable for Tuesday's game against Boston."
    night.injuries = [listed(HART, "day_to_day", reason="Hamstring", detail=note)]
    night.tick("2026-10-27T15:00:00")
    first_change = aware(verdict(HART).changed_at)

    night.injuries = [listed(HART, "day_to_day", reason="Hamstring", written="2026-10-27T16:30:00",
                             detail=note + " Coach Mike Brown called him a game-time decision.")]
    updated = night.tick("2026-10-27T16:40:00")

    row = verdict(HART)
    assert updated.result.records_processed == 1
    assert (row.verdict, aware(row.changed_at), aware(row.updated_at)) == (
        "questionable", first_change, _utc("2026-10-27T16:40:00"))
    assert "game-time decision" in row.detail

    # Still Day-To-Day on ESPN, but the note now rules him out for tonight.
    night.injuries = [listed(HART, "day_to_day", reason="Hamstring", written="2026-10-27T21:00:00",
                             detail="Hart (hamstring) won't play Tuesday against Boston.")]
    ruled_out = night.tick("2026-10-27T21:10:00")

    row = verdict(HART)
    assert (row.verdict, row.previous_verdict, aware(row.changed_at)) == (
        "out", "questionable", _utc("2026-10-27T21:10:00"))
    assert ruled_out.skips == {}


def test_day_to_day_takes_the_blurbs_word_for_his_next_game_on_an_off_day(night):
    """The Caleb Martin read: the Knicks are off Wednesday and play Miami on Thursday.
    Wednesday's verdict is the standing word on Thursday's game (the live prices
    read it so), so the blurb is read against Thursday's game. A day-to-day
    player whose blurb names no status stays day-to-day; player_injuries keeps
    calling that Questionable."""
    wednesday, thursday = GAME_DAY + timedelta(days=1), GAME_DAY + timedelta(days=2)
    _game("0022600120", thursday, "MIA", "NYK", time(19, 30))
    night.injuries = [
        listed(HART, "day_to_day", reason="Hamstring", written="2026-10-28T15:00:00",
               detail="Hart (hamstring) is doubtful for Thursday's game against Miami."),
        listed(BRUNSON, "day_to_day", reason="Ankle", written="2026-10-28T15:00:00"),
    ]
    night.fantasy = fantasy(hart="DAY_TO_DAY", brunson="DAY_TO_DAY")

    night.tick("2026-10-28T16:00:00")

    hart, brunson = verdict(HART, wednesday), verdict(BRUNSON, wednesday)
    assert (hart.verdict, hart.game_id, hart.decided_by) == ("doubtful", None, "espn_injuries")
    assert (brunson.verdict, brunson.game_id) == ("day_to_day", None)
    assert {pid: row[0] for pid, row in injury_rows(wednesday).items()} == {HART: "Doubtful", BRUNSON: "Questionable"}


def test_an_injury_carried_over_from_the_last_game_is_not_news(night):
    # Sunday: Brunson was out for the Knicks' last game, and has been since Friday.
    _game("0022600090", date(2026, 10, 25), "ORL", "NYK", time(18, 0))
    PlayerAvailability.create(
        player=BRUNSON, game_date=date(2026, 10, 25), game_id="0022600090", verdict="out",
        decided_by="espn_injuries", changed_at=_utc("2026-10-23T20:00:00"),
    )
    night.injuries = [listed(BRUNSON), listed(HART, reason="Hamstring")]

    tick = night.tick("2026-10-27T10:02:00")  # the date's first poll

    brunson, hart = verdict(BRUNSON), verdict(HART)
    assert (brunson.verdict, brunson.previous_verdict, aware(brunson.changed_at)) == (
        "out", "out", _utc("2026-10-23T20:00:00"))
    assert (hart.verdict, hart.previous_verdict, aware(hart.changed_at)) == (
        "out", "available", _utc("2026-10-27T10:02:00"))
    assert tick.skips == {} and night.reactions == [(HART, GAME_DAY, "out")]  # Hart's, not Brunson's


def test_the_box_scores_inactive_list_is_final_before_the_tip(night):
    night.injuries = [listed(HART, "day_to_day", reason="Hamstring")]
    night.tick("2026-10-27T16:00:00")

    night.boxes[KNICKS_CELTICS] = box(1, [
        on_box(BRUNSON),  # before the tip ACTIVE may only mean the list is not in yet
        on_box(HART, "INACTIVE", "INACTIVE_INJURY", "Left Hamstring; Strain"),
    ], [on_box(TATUM)])
    tick = night.tick("2026-10-27T22:30:00", sources=(), boxscore_games=(KNICKS_CELTICS,))

    assert tick.result.records_processed == 1
    assert reports(HART)[-1] == (HART, "nba_boxscore", "inactive")
    row = verdict(HART)
    assert (row.verdict, row.final, row.decided_by, row.game_id, row.confidence) == (
        "out", True, "nba_boxscore", KNICKS_CELTICS, 100)
    assert (row.reason, row.detail, row.previous_verdict) == ("INACTIVE_INJURY", "Left Hamstring; Strain", "day_to_day")
    assert verdict(BRUNSON) is None and verdict(TATUM) is None
    assert tick.skips == {}
    # player_injuries gets the box score's word, and for its code the body part ESPN's list names.
    assert injury_rows()[HART] == ("Out", "Hamstring", "Left Hamstring; Strain")


def test_a_box_score_not_up_yet_is_skipped_and_a_dead_feed_costs_only_its_own_reports(night):
    night.down = {"espn_injuries"}
    night.fantasy = fantasy(brunson="OUT", hart="SUSPENSION")
    night.fantasy["somebody nobody knows"] = {"espn_id": 1, "rost_pct": 0.0, "injured": True, "injury_status": "OUT"}
    night.fantasy["a new word"] = {"espn_id": 2, "rost_pct": 0.0, "injured": True, "injury_status": "ON_LEAVE"}

    tick = night.tick("2026-10-27T22:30:00", boxscore_games=(KNICKS_CELTICS,))

    assert tick.result.partial and tick.failures == {"espn_injuries_unavailable": 1}
    assert tick.result.records_processed == 2
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("out", "espn_fantasy")
    assert (verdict(HART).verdict, verdict(HART).reason) == ("out", "Suspension")
    assert tick.skips == {
        "boxscore_not_up": 1, "espn_fantasy_unknown_status": 1, "unmatched_player": 1
    }


# ---- live-stats' hand-off ---------------------------------------------------------------


def _live_poll(at: str, game: dict) -> PipelineResult:
    pipeline = LiveGameStatsPipeline()
    pipeline.nba_extractor.get_live_box_score = lambda _game_id: game
    with freeze_time(at):
        return pipeline._run_sync(nba_date=GAME_DAY, options={"games": [KNICKS_CELTICS]})


def test_live_stats_hands_over_its_box_scores_from_the_tip(night):
    game = box(2, [
        on_box(BRUNSON, points=8),
        on_box(HART, "INACTIVE", "INACTIVE_INJURY", "Left Hamstring; Strain"),
    ], [
        on_box(TATUM, "ACTIVE", "DNP_COACH", "Coach's Decision"),
        on_box(1641700, "ACTIVE", "DND_ILLNESS", "Illness"),  # a two-way player nba.players lacks
    ])

    result = _live_poll("2026-10-28T00:00:00", game)  # 8 PM ET

    assert result.status == ApiStatus.SUCCESS and not result.partial
    assert sorted(reports()) == sorted([
        (BRUNSON, "nba_boxscore", "active"), (HART, "nba_boxscore", "inactive"), (TATUM, "nba_boxscore", "active"),
    ])
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).final) == ("available", True)
    assert (verdict(HART).verdict, verdict(HART).reason) == ("out", "INACTIVE_INJURY")
    # A coach's DNP dressed: he was available.
    assert (verdict(TATUM).verdict, AvailabilityReport.get(AvailabilityReport.player == TATUM).reason) == (
        "available", "DNP_COACH")

    # The next poll reads the same lists: nothing new to log.
    _live_poll("2026-10-28T00:01:00", game)
    assert len(reports()) == 3


def test_a_hurt_player_on_the_active_list_stays_out_after_the_tip(night):
    # Nov 4-9: Capela and Adams were listed ACTIVE for Houston games they sat,
    # one with only an injury description, and went final `available` (and
    # Available on Scout) at the first read after the tip.
    night.injuries = [listed(BRUNSON, detail="Brunson (knee) will not play Tuesday against Boston."),
                      listed(HART, reason="Hamstring")]
    night.fantasy = fantasy(brunson="OUT", hart="OUT")
    night.tick("2026-10-27T16:00:00")
    hart = on_box(HART, "ACTIVE", None, "Left Hamstring Strain")
    brunson = on_box(BRUNSON, "ACTIVE")                 # no reason, no description
    for sat in (hart, brunson):
        sat["statistics"]["minutes"] = "PT00M00.00S"    # never checked in
    game = box(2, [brunson, hart], [on_box(TATUM, points=4)])

    _live_poll("2026-10-28T00:00:00", game)

    assert (verdict(HART).verdict, verdict(HART).decided_by, verdict(HART).final) == ("out", "nba_boxscore", True)
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).final) == ("out", False)
    assert (BRUNSON, "nba_boxscore", "active") not in reports(BRUNSON)
    injuries = injury_rows()
    assert injuries[HART][0] == "Out" and injuries[BRUNSON][0] == "Out"


def test_record_boxscore_trusts_a_pre_tip_active_only_to_take_back_an_inactive(night):
    now = _utc("2026-10-27T22:40:00")
    inactive = box(1, [on_box(HART, "INACTIVE", "INACTIVE_INJURY", "Left Hamstring; Strain")])
    assert record_boxscore(GAME_DAY, [(KNICKS_CELTICS, inactive, False)], now=now, run_id=None).reports == 1

    back = box(1, [on_box(HART), on_box(BRUNSON)])
    result = record_boxscore(GAME_DAY, [(KNICKS_CELTICS, back, False)], now=_utc("2026-10-27T22:50:00"), run_id=None)

    assert result.reports == 1
    assert reports() == [(HART, "nba_boxscore", "inactive"), (HART, "nba_boxscore", "active")]
    assert [(c.player_id, c.verdict, c.changed) for c in result.verdicts] == [(HART, "available", True)]


# ---- nba.player_injuries ----------------------------------------------------------------


def test_player_injuries_gets_the_verdicts_and_clears_a_player_once_both_feeds_have_reported(night):
    PlayerInjury.create(player=CURRY, report_date=date(2026, 10, 26), status="Out", injury_type="Ankle")
    PlayerInjury.create(player=JAMES, report_date=date(2026, 10, 24), status="Questionable")
    night.injuries = [listed(BRUNSON, detail="Brunson (knee) will not play Tuesday.")]

    night.tick("2026-10-27T16:00:00", sources=("espn_injuries",))
    # Curry is on no list today, but fantasy has not reported: it may yet have him out.
    assert injury_rows() == {BRUNSON: ("Out", "Knee", "Brunson (knee) will not play Tuesday.")}

    night.fantasy = fantasy(brunson="OUT")
    night.tick("2026-10-27T16:15:00", sources=("espn_fantasy",))
    assert injury_rows() == {
        BRUNSON: ("Out", "Knee", "Brunson (knee) will not play Tuesday."),
        CURRY: ("Available", None, None),
        JAMES: ("Available", None, None),
    }

    # The copy is idempotent: the next run has nothing to write.
    assert write_injuries_compat(GAME_DAY, run_id=None) == 0


def test_the_day_espn_expects_him_back_is_copied_whoever_ruled_him_out(night):
    night.injuries = [listed(HART, reason="Hamstring", returns=date(2026, 12, 1)),
                      listed(TATUM, reason="Ankle", returns=GAME_DAY),
                      listed(CURRY, "day_to_day", reason="Ankle", returns=GAME_DAY)]
    night.report = nba_report("2026-10-27T17:30", filed("NYK", line(HART, reason="Left Hamstring Strain")),
                              filed("BOS", line(TATUM, reason="Right Ankle Sprain")))
    night.tick("2026-10-27T21:32:00", sources=("espn_injuries", *REPORT))

    def copied(pid):
        row = PlayerInjury.get(PlayerInjury.player == pid, PlayerInjury.report_date == GAME_DAY)
        return row.status, row.injury_type, row.expected_return

    # the report decided it and gives no day; Tatum's has come without him
    assert (verdict(HART).decided_by, verdict(HART).expected_return) == ("nba_report", None)
    assert copied(HART) == ("Out", "Left Hamstring Strain", date(2026, 12, 1))
    assert copied(TATUM) == ("Out", "Right Ankle Sprain", None)
    assert copied(CURRY) == ("Questionable", "Ankle", GAME_DAY)

    # the box score settles it: a code for a reason and no day, so both are ESPN's
    game = box(2, [on_box(HART, "INACTIVE", "INACTIVE_INJURY", "Left Hamstring; Strain")], [on_box(TATUM, points=4)])
    _live_poll("2026-10-28T00:00:00", game)
    assert verdict(HART).decided_by == "nba_boxscore"
    write_injuries_compat(GAME_DAY, run_id=None)
    assert copied(HART) == ("Out", "Hamstring", date(2026, 12, 1))


def test_with_the_copy_off_player_injuries_is_left_alone(night, monkeypatch):
    monkeypatch.setattr(settings, "availability_writes_injuries", False)
    night.injuries = [listed(BRUNSON)]
    night.tick("2026-10-27T16:00:00")
    assert verdict(BRUNSON).verdict == "out"
    assert injury_rows() == {}


def test_a_failed_injuries_copy_still_passes_on_the_late_scratches(night, monkeypatch):
    from pipelines import availability as module

    def broken(game_date, run_id):
        raise RuntimeError("player_injuries is locked")

    monkeypatch.setattr(module, "write_injuries_compat", broken)
    night.injuries = [listed(BRUNSON)]

    tick = night.tick("2026-10-27T16:00:00")

    assert verdict(BRUNSON).verdict == "out"
    assert night.reactions == [(BRUNSON, GAME_DAY, "out")]
    assert tick.failures == {"injuries_write_failed": 1}


# ---- the NBA's report -------------------------------------------------------------------


def test_the_report_is_read_once_per_stamp_and_written_under_each_games_date(night):
    """The real 7:30 PM report of 2026-12-03, through the real parser: Caleb Martin is
    Doubtful for Dallas's game the next day, the line a lane picked him up without."""
    thursday, friday = date(2026, 12, 3), date(2026, 12, 4)
    MARTIN, SASSER, GIANNIS, MOBLEY = 1628997, 1631204, 203507, 1630596
    for pid, name, team in ((MARTIN, "Caleb Martin", "DAL"), (SASSER, "Marcus Sasser", "DAL"),
                            (GIANNIS, "Giannis Antetokounmpo", "MIA"), (MOBLEY, "Evan Mobley", "CLE")):
        Player.create(id=pid, name=name, name_normalized=normalize_name(name), espn_id=pid + 7)
        PlayerProfile.create(player=pid, team=team, to_year=None)
    _game("0022600337", thursday, "MIA", "WAS", time(19, 30))
    _game("0022600338", thursday, "CHI", "CLE", time(20, 0))
    _game("0022600345", friday, "DAL", "SAS", time(21, 30))
    night.report = (REPORT_FIXTURES / "Injury-Report_2026-12-03_07_30PM.pdf").read_bytes()

    tick = night.tick("2026-12-04T00:32:00", sources=REPORT)          # 7:32 PM ET on the 3rd

    stamp = datetime(2026, 12, 3, 19, 30, tzinfo=ET)
    assert night.report_requests == [stamp] and report_read() == stamp
    assert tick.result.records_processed == 4 and not tick.failures
    # The report's other 44 lines: nobody seeded. Mobley's out has no backend to go to here.
    assert tick.skips == {"nba_report_unmatched_player": 44}
    logged = {(r.player_id, r.game_date, r.game_id): r for r in AvailabilityReport.select()}
    martin = logged[(MARTIN, friday, "0022600345")]
    assert (martin.source, martin.status, martin.reason, martin.detail, martin.confidence) == (
        "nba_report", "doubtful", "Left Ankle Sprain", "Injury/Illness - Left Ankle Sprain", 90)
    assert aware(martin.source_time) == stamp and aware(martin.observed_at) == _utc("2026-12-04T00:32:00")
    assert {(pid, day): r.status for (pid, day, _), r in logged.items()} == {
        (MARTIN, friday): "doubtful", (SASSER, friday): "doubtful",
        (GIANNIS, thursday): "available", (MOBLEY, thursday): "out",
    }
    # Friday's verdict exists on Thursday evening: the live prices cap Friday's game by it.
    row = verdict(MARTIN, friday)
    assert (row.verdict, row.decided_by, row.game_id, row.final) == ("doubtful", "nba_report", "0022600345", False)
    assert verdict(MARTIN, thursday) is None                          # Dallas is off: nothing said about Thursday
    assert (verdict(MOBLEY, thursday).verdict, verdict(GIANNIS, thursday).verdict) == ("out", "available")
    # Only the day's own games are late-scratch news (Mobley's has not tipped; Miami's has).
    assert night.reactions == [(MOBLEY, thursday, "out")]

    again = night.tick("2026-12-04T00:34:00", sources=REPORT)         # the same stamp: not asked for again
    assert night.report_requests == [stamp]
    assert (again.result.records_processed, again.skips) == (0, {"nba_report_nothing_new": 1})

    night.tick("2026-12-04T00:46:30", sources=REPORT)                 # 7:45's report says the same
    assert night.report_requests[-1] == stamp + timedelta(minutes=15) and report_read() == stamp + timedelta(minutes=15)
    assert AvailabilityReport.select().count() == 4
    assert aware(AvailabilityReport.get(AvailabilityReport.player == MARTIN).source_time) == stamp


def test_news_moves_the_verdict_first_and_the_report_takes_it_back_when_its_line_changes(night):
    night.report = nba_report("2026-10-27T13:30", filed("NYK", line(BRUNSON, "questionable")))
    night.tick("2026-10-27T17:32:00", sources=REPORT)                 # 1:32 PM ET
    row = verdict(BRUNSON)
    assert (row.verdict, row.decided_by, row.reason) == ("questionable", "nba_report", "Left Ankle Sprain")

    # 3 PM: Rotowire, through ESPN's list, rules him out. The report still reads Questionable.
    ruled_out = "Brunson (ankle) has been ruled out for Tuesday's game against Boston."
    night.injuries = [listed(BRUNSON, "day_to_day", reason="Ankle", written="2026-10-27T19:00:00", detail=ruled_out)]
    night.report = nba_report("2026-10-27T15:00", filed("NYK", line(BRUNSON, "questionable")))
    night.tick("2026-10-27T19:02:00", sources=("espn_injuries", "nba_report"))
    row = verdict(BRUNSON)
    assert (row.verdict, row.previous_verdict, row.decided_by, row.detail) == (
        "out", "questionable", "espn_injuries", ruled_out)
    assert night.reactions == [(BRUNSON, GAME_DAY, "out")]
    assert [r for r in reports(BRUNSON) if r[1] == "nba_report"] == [(BRUNSON, "nba_report", "questionable")]

    # 4:30 PM: the report catches up. Same verdict, now the report's; nothing new for the swap.
    night.report = nba_report("2026-10-27T16:30", filed("NYK", line(BRUNSON, "out")))
    night.tick("2026-10-27T20:32:00", sources=REPORT)
    row = verdict(BRUNSON)
    assert (row.verdict, row.decided_by, aware(row.changed_at)) == ("out", "nba_report", _utc("2026-10-27T19:02:00"))
    assert len(night.reactions) == 1

    # 6 PM: the team upgrades him on the report. The afternoon's note is older than that.
    night.report = nba_report("2026-10-27T18:00", filed("NYK", line(BRUNSON, "available")))
    night.tick("2026-10-27T22:02:00", sources=("espn_injuries", "nba_report"))
    row = verdict(BRUNSON)
    assert (row.verdict, row.previous_verdict, row.decided_by) == ("available", "out", "nba_report")
    assert night.reactions[-1] == (BRUNSON, GAME_DAY, "available")


def test_a_player_taken_off_the_report_is_available_once_his_team_has_filed(night):
    night.report = nba_report("2026-10-27T13:30",
                              filed("NYK", line(BRUNSON, "questionable"), line(HART, "out")),
                              filed("BOS", line(TATUM, "doubtful")))
    night.tick("2026-10-27T17:32:00", sources=REPORT)
    assert (verdict(BRUNSON).verdict, verdict(TATUM).verdict) == ("questionable", "doubtful")

    # Brunson is off the Knicks' list; Boston's block reads NOT YET SUBMITTED for a moment.
    night.report = nba_report("2026-10-27T17:30", filed("NYK", line(HART, "out")), filed("BOS", submitted=False))
    tick = night.tick("2026-10-27T21:32:00", sources=REPORT)

    assert tick.result.records_processed == 1
    assert reports(BRUNSON) == [(BRUNSON, "nba_report", "questionable"), (BRUNSON, "nba_report", "available")]
    row = verdict(BRUNSON)
    assert (row.verdict, row.previous_verdict, row.decided_by) == ("available", "questionable", "nba_report")
    assert verdict(TATUM).verdict == "doubtful" and verdict(HART).verdict == "out"


def test_a_list_with_nobody_on_it_clears_who_missed_the_last_game(night):
    """Tatum and Hart were out on Tuesday, Hart by his coach. Wednesday's report has the Lakers'
    list and no row for the Celtics or the Knicks: both filed, with nobody to report."""
    wednesday = GAME_DAY + timedelta(days=1)
    _game("0022600110", wednesday, "LAL", "NYK", time(22, 0))
    _game("0022600111", wednesday, "GSW", "BOS", time(22, 0))
    for pid, reason in ((TATUM, "Right Achilles; Repair"), (HART, "INACTIVE_COACH")):
        PlayerAvailability.create(player=pid, game_date=GAME_DAY, game_id=KNICKS_CELTICS, verdict="out", final=True,
                                  decided_by="nba_boxscore", reason=reason)
    lakers = filed("LAL", line(JAMES, "out"), game=("NYK", "LAL"), day=wednesday)
    warriors = filed("GSW", line(CURRY, "probable"), game=("BOS", "GSW"), day=wednesday)

    # Not filed yet, and then filed: the difference is one row, for the one it clears.
    night.report = nba_report("2026-10-28T12:00", lakers, warriors,
                              filed("BOS", submitted=False, game=("BOS", "GSW"), day=wednesday))
    night.tick("2026-10-28T16:02:00", sources=REPORT)
    assert verdict(TATUM, wednesday) is None
    night.report = nba_report("2026-10-28T13:00", lakers, warriors)
    night.tick("2026-10-28T17:02:00", sources=REPORT)

    row = verdict(TATUM, wednesday)
    assert (row.verdict, row.previous_verdict, row.decided_by, row.game_id) == (
        "available", "out", "nba_report", "0022600111")
    assert row.moved_at is not None and night.reactions[-1] == (TATUM, wednesday, "available")
    assert verdict(HART, wednesday) is None and reports(HART) == []

    # The same list a quarter hour later is not news.
    night.report = nba_report("2026-10-28T13:15", lakers, warriors)
    assert night.tick("2026-10-28T17:16:00", sources=REPORT).result.records_processed == 0


def test_a_name_stored_with_its_accents_is_matched_by_the_reports_plain_spelling(night):
    """nba.players has "Nikola Jokić" and, as its writers stored it until backend's migration
    0092, name_normalized "nikola jokić". The report prints "Jokic, Nikola"; ESPN's list, read
    here with an id we do not have, "Nikola Jokic"."""
    JOKIC = 203999
    Player.create(id=JOKIC, name="Nikola Jokić", name_normalized="nikola jokić", espn_id=3112335)
    PlayerProfile.create(player=JOKIC, team="DEN", to_year=None)
    _game("0022600103", GAME_DAY, "DEN", "UTA", time(21, 0))
    listed_as = ReportEntry(name="Nikola Jokic", listed_as="Jokic, Nikola", status="questionable",
                            status_text="Questionable", reason="Left Wrist Sprain",
                            detail="Injury/Illness - Left Wrist Sprain")
    night.report = nba_report("2026-10-27T13:30", filed("DEN", listed_as, game=("UTA", "DEN")))
    tick = night.tick("2026-10-27T17:32:00", sources=REPORT)

    assert tick.skips == {} and tick.result.records_processed == 1
    row = verdict(JOKIC)
    assert (row.verdict, row.decided_by, row.game_id) == ("questionable", "nba_report", "0022600103")

    night.injuries = [EspnInjury(
        item_id="note-jokic", espn_id=999999, name="Nikola Jokic", team="DEN", status="out", espn_status="Out",
        fantasy_status=None, reason="Wrist", detail="Jokic (wrist) is out.", long_comment=None,
        expected_return=None, source_time=_utc("2026-10-27T18:00:00"),
    )]
    night.tick("2026-10-27T18:10:00", sources=("espn_injuries",))
    assert (verdict(JOKIC).verdict, verdict(JOKIC).decided_by) == ("out", "espn_injuries")


def test_tomorrows_game_gets_its_verdict_today_and_its_late_scratch_on_the_day(night):
    wednesday = GAME_DAY + timedelta(days=1)
    _game("0022600110", wednesday, "LAL", "NYK", time(22, 0))
    night.report = nba_report(
        "2026-10-27T17:30",
        filed("NYK", line(HART, "probable", "Rest")),                                         # tonight
        filed("NYK", line(BRUNSON, "doubtful"), game=("NYK", "LAL"), day=wednesday),          # tomorrow
        filed("LAL", submitted=False, game=("NYK", "LAL"), day=wednesday),
    )
    tick = night.tick("2026-10-27T21:32:00", sources=REPORT)

    assert tick.result.records_processed == 2
    ahead = verdict(BRUNSON, wednesday)
    assert (ahead.verdict, ahead.decided_by, ahead.game_id) == ("doubtful", "nba_report", "0022600110")
    assert verdict(BRUNSON) is None and verdict(HART).verdict == "probable"
    assert night.reactions == []                                      # probable is no scratch; tomorrow's is not today's

    # Wednesday's first run, 6:02 AM ET, with nothing new to read: the line the report wrote
    # last evening is news now, once, and keeps the time the report said it.
    night.report = None
    night.tick("2026-10-28T10:02:00", sources=REPORT)
    assert night.reactions == [(BRUNSON, wednesday, "doubtful")]
    row = verdict(BRUNSON, wednesday)
    assert (row.verdict, row.previous_verdict, row.decided_by) == ("doubtful", "available", "nba_report")
    assert aware(row.changed_at) == _utc("2026-10-27T21:32:00") and aware(row.updated_at) == _utc("2026-10-28T10:02:00")
    night.tick("2026-10-28T10:04:00", sources=REPORT)
    assert len(night.reactions) == 1

    # ESPN's first read of the day joins the report's line in the day's own log.
    night.injuries = [listed(BRUNSON, "day_to_day", reason="Ankle", written="2026-10-28T14:00:00",
                             detail="Brunson (ankle) has been ruled out for Wednesday's game against the Lakers.")]
    night.tick("2026-10-28T14:10:00", sources=("espn_injuries",))
    row = verdict(BRUNSON, wednesday)
    assert (row.verdict, row.previous_verdict, row.decided_by) == ("out", "doubtful", "espn_injuries")
    assert night.reactions[-1] == (BRUNSON, wednesday, "out") and len(night.reactions) == 2


def test_an_injury_the_report_repeats_for_tomorrow_is_not_news_on_the_day(night):
    wednesday = GAME_DAY + timedelta(days=1)
    _game("0022600110", wednesday, "LAL", "NYK", time(22, 0))
    night.injuries = [listed(BRUNSON)]                                # out tonight, as ESPN has it
    night.report = nba_report(
        "2026-10-27T17:30",
        filed("NYK", line(BRUNSON, "out")),
        filed("NYK", line(BRUNSON, "out"), game=("NYK", "LAL"), day=wednesday),
        filed("LAL", game=("NYK", "LAL"), day=wednesday),
    )
    night.tick("2026-10-27T21:32:00", sources=("espn_injuries", "nba_report"))
    assert night.reactions == [(BRUNSON, GAME_DAY, "out")]
    went_out = aware(verdict(BRUNSON).changed_at)

    night.report = None
    night.tick("2026-10-28T10:02:00", sources=REPORT)                 # Wednesday's first run

    row = verdict(BRUNSON, wednesday)
    assert (row.verdict, row.previous_verdict, aware(row.changed_at)) == ("out", "out", went_out)
    assert night.reactions == [(BRUNSON, GAME_DAY, "out")]            # still out: no second scratch


def test_a_report_that_cannot_be_read_costs_only_itself(night, monkeypatch):
    night.injuries = [listed(BRUNSON)]
    night.down = {"nba_report"}
    down = night.tick("2026-10-27T17:32:00", sources=("espn_injuries", "nba_report"))
    assert down.failures == {"nba_report_unavailable": 1} and verdict(BRUNSON).verdict == "out"
    assert report_read() is None                                      # asked for again on the next tick

    # A file the parser does not know: one failure for that stamp, then it is left alone.
    night.down = set()
    night.report = b"%PDF a made report"

    def unknown_layout(pdf):
        raise ReportLayoutError("no header row (Game Date ... Reason)")

    monkeypatch.setattr(night, "_parse", unknown_layout)
    odd = night.tick("2026-10-27T17:34:00", sources=REPORT)
    assert odd.failures == {"nba_report_unreadable": 1}
    assert report_read() == datetime(2026, 10, 27, 13, 30, tzinfo=ET)
    asked = len(night.report_requests)
    quiet = night.tick("2026-10-27T17:36:00", sources=REPORT)
    assert (quiet.failures, quiet.skips, len(night.report_requests)) == ({}, {"nba_report_nothing_new": 1}, asked)

    # Nothing up yet at the new stamp, and the one before it is read: nothing to do.
    monkeypatch.undo()
    night.report = None
    early = night.tick("2026-10-27T17:46:00", sources=REPORT)
    assert early.skips == {"nba_report_nothing_new": 1} and not early.failures


def test_with_the_report_switched_off_it_is_never_asked_for(night, monkeypatch):
    monkeypatch.setattr(settings, "availability_reads_nba_report", False)
    night.report = nba_report("2026-10-27T13:30", filed("NYK", line(BRUNSON, "questionable")))
    tick = night.tick("2026-10-27T17:32:00", sources=REPORT)
    assert night.report_requests == [] and reports() == [] and tick.skips == {}


def test_switched_off_what_the_report_said_leaves_the_verdicts_and_switched_on_it_is_back(night, monkeypatch):
    night.injuries = [listed(BRUNSON, "day_to_day", reason="Ankle")]
    night.report = nba_report("2026-10-27T13:30", filed("NYK", line(BRUNSON, "out"), line(HART, "doubtful")))
    night.tick("2026-10-27T17:32:00", sources=("espn_injuries", "nba_report"))
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("out", "nba_report")
    asked = len(night.report_requests)

    # Off: the next tick, with no feed of ESPN's read, resolves him again from what ESPN last said.
    monkeypatch.setattr(settings, "availability_reads_nba_report", False)
    off = night.tick("2026-10-27T17:34:00", sources=REPORT)
    assert len(night.report_requests) == asked and off.result.records_processed == 0
    row = verdict(BRUNSON)
    assert (row.verdict, row.previous_verdict, row.decided_by) == ("day_to_day", "out", "espn_injuries")
    assert (BRUNSON, "nba_report", "out") in reports(BRUNSON)         # its lines stay in the log
    # Nothing else speaks for Hart, so there is nothing to resolve him from: his row stays.
    assert (verdict(HART).verdict, verdict(HART).decided_by) == ("doubtful", "nba_report")
    night.tick("2026-10-27T17:36:00", sources=REPORT)
    assert verdict(BRUNSON).decided_by == "espn_injuries"

    # On again, which takes a restart: the first report the new process reads resolves everyone
    # it names, though its lines are the ones already in the log and nothing new is written.
    monkeypatch.setattr(settings, "availability_reads_nba_report", True)
    mark_report_read(None)
    on = night.tick("2026-10-27T17:38:00", sources=REPORT)
    assert on.result.records_processed == 0
    row = verdict(BRUNSON)
    assert (row.verdict, row.previous_verdict, row.decided_by) == ("out", "day_to_day", "nba_report")


@pytest.mark.parametrize("old_team_plays", [False, True], ids=["old team off", "old team plays another game"])
def test_a_traded_players_line_keeps_the_reports_game_on_the_day(night, old_team_plays):
    """Curry is listed with the Lakers for tomorrow while his profile still says Golden
    State. The day's first look has only his id to go on: the game is the one the report
    named him for, whatever Golden State does that night, and his scratch is posted."""
    wednesday = GAME_DAY + timedelta(days=1)
    _game("0022600110", wednesday, "LAL", "NYK", time(22, 0))
    if old_team_plays:
        _game("0022600111", wednesday, "GSW", "BOS", time(19, 0))
    night.report = nba_report(
        "2026-10-27T17:30",
        filed("LAL", line(CURRY, "doubtful"), game=("NYK", "LAL"), day=wednesday),
        filed("NYK", game=("NYK", "LAL"), day=wednesday),
    )
    night.tick("2026-10-27T21:32:00", sources=REPORT)
    ahead = verdict(CURRY, wednesday)
    assert (ahead.verdict, ahead.game_id) == ("doubtful", "0022600110") and night.reactions == []

    night.report = None
    night.tick("2026-10-28T10:02:00", sources=REPORT)                 # Wednesday's first run

    row = verdict(CURRY, wednesday)
    assert (row.verdict, row.decided_by, row.game_id) == ("doubtful", "nba_report", "0022600110")
    assert night.reactions == [(CURRY, wednesday, "doubtful")]


def test_a_failed_write_of_tomorrows_games_still_posts_todays_scratch_and_is_tried_again(night, monkeypatch):
    wednesday = GAME_DAY + timedelta(days=1)
    _game("0022600110", wednesday, "LAL", "NYK", time(22, 0))
    night.report = nba_report(
        "2026-10-27T17:30",
        filed("NYK", line(HART, "out")),
        filed("NYK", line(BRUNSON, "doubtful"), game=("NYK", "LAL"), day=wednesday),
        filed("LAL", submitted=False, game=("NYK", "LAL"), day=wednesday),
    )

    def connection_lost(*args, **kwargs):
        raise psycopg2.OperationalError("server closed the connection unexpectedly")

    monkeypatch.setattr(AvailabilityPipeline, "_write_report_ahead", staticmethod(connection_lost))
    failed = night.tick("2026-10-27T21:32:00", sources=REPORT)

    assert failed.failures == {"nba_report_ahead_failed": 1} and failed.result.records_processed == 1
    assert verdict(HART).verdict == "out" and night.reactions == [(HART, GAME_DAY, "out")]
    assert verdict(BRUNSON, wednesday) is None
    assert report_read() is None                                      # so the next tick reads it again

    monkeypatch.undo()
    again = night.tick("2026-10-27T21:34:00", sources=REPORT)
    assert report_read() == datetime(2026, 10, 27, 17, 30, tzinfo=ET) and not again.failures
    assert again.result.records_processed == 1                        # tomorrow's line; today's is not written twice
    assert verdict(BRUNSON, wednesday).verdict == "doubtful"
    assert night.reactions == [(HART, GAME_DAY, "out")]               # and not posted twice


# ---- news claims, and what the report does about one it never repeats ---------------------


def test_a_claim_moves_the_verdict_and_the_report_answers_it_when_the_teams_list_changes_without_him(night):
    # 1 PM ET: a note has Brunson out tonight. Nothing else has named him.
    claim(BRUNSON, "out", "2026-10-27T17:00:00", note="Jalen Brunson: Out Tuesday")
    row = verdict(BRUNSON)
    assert (row.verdict, row.decided_by, row.game_id, row.detail, row.confidence) == (
        "out", "news_claim", KNICKS_CELTICS, "Jalen Brunson: Out Tuesday", 58)
    assert night.hear("2026-10-27T17:02:00") == [(BRUNSON, GAME_DAY, "out")]      # tonight's game: a late scratch

    # 1:30 PM: the Knicks' list reads differently (Hart is new on it), and Brunson is not on it.
    night.report = nba_report("2026-10-27T13:30", filed("NYK", line(HART, "out")))
    tick = night.tick("2026-10-27T17:32:00", sources=REPORT)

    assert tick.result.records_processed == 2
    assert reports(BRUNSON) == [(BRUNSON, "news_claim", "out"), (BRUNSON, "nba_report", "available")]
    answer = AvailabilityReport.get((AvailabilityReport.player == BRUNSON) & (AvailabilityReport.source == "nba_report"))
    assert aware(answer.source_time) == datetime(2026, 10, 27, 13, 30, tzinfo=ET) and answer.game_id == KNICKS_CELTICS
    row = verdict(BRUNSON)
    assert (row.verdict, row.previous_verdict, row.decided_by) == ("available", "out", "nba_report")
    assert sorted(night.reactions[1:]) == sorted([(HART, GAME_DAY, "out"), (BRUNSON, GAME_DAY, "available")])

    # 1:45 PM: the same list again. Nothing is said twice.
    night.report = nba_report("2026-10-27T13:45", filed("NYK", line(HART, "out")))
    assert night.tick("2026-10-27T17:47:00", sources=REPORT).result.records_processed == 0

    # 2 PM: a newer note has him out after all. It is the latest word, and a list the Knicks
    # have not touched since 1:30 does not take it back at 2:15.
    claim(BRUNSON, "out", "2026-10-27T18:00:00")
    night.report = nba_report("2026-10-27T14:15", filed("NYK", line(HART, "out")))
    quiet = night.tick("2026-10-27T18:17:00", sources=REPORT)
    assert quiet.result.records_processed == 0
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("out", "news_claim")

    # 2:30 PM: the Knicks move Hart to doubtful and still leave Brunson off: he plays.
    night.report = nba_report("2026-10-27T14:30", filed("NYK", line(HART, "doubtful")))
    night.tick("2026-10-27T18:32:00", sources=REPORT)
    assert reports(BRUNSON)[-1] == (BRUNSON, "nba_report", "available") and len(reports(BRUNSON)) == 4
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("available", "nba_report")


def test_a_note_read_after_his_teams_list_changed_without_him_never_moves_the_verdict(night):
    """The note was written at 1:20 PM; the Knicks changed their list at 1:30, leaving Brunson
    off; the note reaches us at 1:40. The log has the report's answer already, so it is written
    with the claim: he is not out for the quarter hour until the next report, and no swap is made."""
    night.report = nba_report("2026-10-27T13:30", filed("NYK", line(HART, "out")))
    night.tick("2026-10-27T17:32:00", sources=REPORT)
    night.reactions.clear()

    claim(BRUNSON, "out", "2026-10-27T17:20:00", read="2026-10-27T17:40:00")

    assert night.hear("2026-10-27T17:42:00") == []
    assert reports(BRUNSON) == [(BRUNSON, "news_claim", "out"), (BRUNSON, "nba_report", "available")]
    answer = AvailabilityReport.get((AvailabilityReport.player == BRUNSON) & (AvailabilityReport.source == "nba_report"))
    assert aware(answer.source_time) == datetime(2026, 10, 27, 13, 30, tzinfo=ET)       # as of the change
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("available", "nba_report")
    # The next report repeats the list and has nothing to add.
    night.report = nba_report("2026-10-27T13:45", filed("NYK", line(HART, "out")))
    assert night.tick("2026-10-27T17:47:00", sources=REPORT).result.records_processed == 0

    # A note about a player who is on the list is another matter: Hart's line is from 1:30, and
    # a note written at 1:35 that has him doubtful is the later word, whenever it is read.
    claim(HART, "doubtful", "2026-10-27T17:35:00", read="2026-10-27T17:50:00")
    assert reports(HART) == [(HART, "nba_report", "out"), (HART, "news_claim", "doubtful")]
    assert (verdict(HART).verdict, verdict(HART).decided_by) == ("doubtful", "news_claim")


def test_a_teammate_taken_off_the_list_is_the_team_changing_it(night):
    night.report = nba_report("2026-10-27T13:30", filed("NYK", line(HART, "out")))
    night.tick("2026-10-27T17:32:00", sources=REPORT)
    night.report = nba_report("2026-10-27T14:30", filed("NYK"))       # 2:30 PM: Hart is off it, nobody is on it
    night.tick("2026-10-27T18:32:00", sources=REPORT)

    claim(BRUNSON, "out", "2026-10-27T18:00:00", read="2026-10-27T18:40:00")      # written at 2, read at 2:40

    answer = AvailabilityReport.get((AvailabilityReport.player == BRUNSON) & (AvailabilityReport.source == "nba_report"))
    assert aware(answer.source_time) == datetime(2026, 10, 27, 14, 30, tzinfo=ET)
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("available", "nba_report")


def test_the_reports_answer_to_one_claim_is_not_his_team_changing_its_list(night):
    """Tomorrow's Knicks list is filed with nobody on it. That answers Sunday's note about
    Brunson, as of the report that first carried the list. It does not date the list: a note
    about Hart written at 3 PM and read at 6 has no change after it to be answered by."""
    wednesday = GAME_DAY + timedelta(days=1)
    _game("0022600110", wednesday, "LAL", "NYK", time(22, 0))
    claim(BRUNSON, "out", "2026-10-25T20:00:00", day=wednesday, game_id="0022600110")
    empty_list = (filed("NYK", game=("NYK", "LAL"), day=wednesday),
                  filed("LAL", submitted=False, game=("NYK", "LAL"), day=wednesday))
    night.report = nba_report("2026-10-27T17:30", *empty_list)
    night.tick("2026-10-27T21:32:00", sources=REPORT)
    assert (verdict(BRUNSON, wednesday).verdict, verdict(BRUNSON, wednesday).decided_by) == ("available", "nba_report")

    claim(HART, "doubtful", "2026-10-27T19:00:00", read="2026-10-27T22:00:00", day=wednesday, game_id="0022600110")

    assert reports(HART) == [(HART, "news_claim", "doubtful")]
    night.report = nba_report("2026-10-27T18:15", *empty_list)
    assert night.tick("2026-10-27T22:17:00", sources=REPORT).result.records_processed == 0
    assert (verdict(HART, wednesday).verdict, verdict(HART, wednesday).decided_by) == ("doubtful", "news_claim")


def test_a_claim_days_ahead_stands_until_the_report_first_carries_his_teams_list(night):
    """Sunday: notes have Brunson and LeBron out for Wednesday's Knicks-Lakers game, two days
    before the report lists it. Tuesday at 5:30 PM it does: the Knicks have filed, with nobody
    on their list, and the Lakers have not."""
    wednesday = GAME_DAY + timedelta(days=1)
    _game("0022600110", wednesday, "LAL", "NYK", time(22, 0))
    for pid in (BRUNSON, JAMES):
        claim(pid, "out", "2026-10-25T20:00:00", day=wednesday, game_id="0022600110")
        assert night.hear("2026-10-25T20:02:00") == []                # not today's game: nobody is told yet
    assert [(verdict(pid, wednesday).verdict, verdict(pid, wednesday).decided_by) for pid in (BRUNSON, JAMES)] == [
        ("out", "news_claim")] * 2

    night.report = nba_report(
        "2026-10-27T17:30",
        filed("NYK", line(HART, "out")),                                              # tonight
        filed("NYK", game=("NYK", "LAL"), day=wednesday),                             # tomorrow: nobody listed
        filed("LAL", submitted=False, game=("NYK", "LAL"), day=wednesday),
    )
    night.tick("2026-10-27T21:32:00", sources=REPORT)

    brunson, james = verdict(BRUNSON, wednesday), verdict(JAMES, wednesday)
    assert (brunson.verdict, brunson.previous_verdict, brunson.decided_by) == ("available", "out", "nba_report")
    assert (james.verdict, james.decided_by) == ("out", "news_claim")
    assert night.reactions == [(HART, GAME_DAY, "out")]

    # Wednesday's first run: LeBron's out, known since Sunday, is the day's late scratch.
    # Brunson, back to what he was at his last game, is not news. Hart is: out on Tuesday, and
    # not on the list the Knicks filed for Wednesday.
    night.report = None
    night.tick("2026-10-28T10:02:00", sources=REPORT)
    assert sorted(night.reactions[1:]) == [(JAMES, wednesday, "out"), (HART, wednesday, "available")]
    assert aware(verdict(JAMES, wednesday).changed_at) == _utc("2026-10-25T20:00:00")


def test_the_report_and_a_claim_about_a_player_it_names_are_weighed_by_time(night):
    night.report = nba_report("2026-10-27T13:30", filed("NYK", line(BRUNSON, "questionable")))
    night.tick("2026-10-27T17:32:00", sources=REPORT)

    # An older note, read late, does not overrule the line; a newer one does.
    claim(BRUNSON, "out", "2026-10-27T16:00:00")
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("questionable", "nba_report")
    claim(BRUNSON, "out", "2026-10-27T18:00:00")
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("out", "news_claim")

    # The same line again is not the report speaking again; a changed one is.
    night.report = nba_report("2026-10-27T14:15", filed("NYK", line(BRUNSON, "questionable")))
    night.tick("2026-10-27T18:17:00", sources=REPORT)
    assert verdict(BRUNSON).verdict == "out" and len(reports(BRUNSON)) == 3
    night.report = nba_report("2026-10-27T14:30", filed("NYK", line(BRUNSON, "probable")))
    night.tick("2026-10-27T18:32:00", sources=REPORT)
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("probable", "nba_report")


def test_back_in_shadow_the_claims_leave_the_verdicts_and_the_report_answers_none(night, monkeypatch):
    night.injuries = [listed(BRUNSON, "day_to_day", reason="Ankle")]
    night.tick("2026-10-27T16:00:00", sources=("espn_injuries",))
    claim(BRUNSON, "out", "2026-10-27T17:00:00")
    claim(HART, "out", "2026-10-27T17:00:00")
    claim(TATUM, "doubtful", "2026-10-27T17:00:00")
    assert [verdict(pid).decided_by for pid in (BRUNSON, HART, TATUM)] == ["news_claim"] * 3
    wednesday = GAME_DAY + timedelta(days=1)                          # and one about tomorrow's game
    _game("0022600110", wednesday, "LAL", "NYK", time(22, 0))
    claim(JAMES, "out", "2026-10-27T17:00:00", day=wednesday, game_id="0022600110")
    night.hear("2026-10-27T17:02:00")
    night.reactions.clear()

    # NEWS_CLAIMS_LIVE=false: the next tick resolves each of them again without his claim.
    monkeypatch.setattr(settings, "news_claims_live", False)
    night.report = nba_report("2026-10-27T13:30", filed("BOS", line(TATUM, "probable")))
    off = night.tick("2026-10-27T17:32:00", sources=REPORT)

    brunson, hart, tatum = verdict(BRUNSON), verdict(HART), verdict(TATUM)
    assert (brunson.verdict, brunson.previous_verdict, brunson.decided_by) == ("day_to_day", "out", "espn_injuries")
    assert (tatum.verdict, tatum.decided_by) == ("probable", "nba_report")
    # Only the claim spoke for Hart: with it gone nothing says he is hurt, and no source decides.
    assert (hart.verdict, hart.previous_verdict, hart.decided_by, hart.detail) == ("available", "out", None, None)
    assert night.reactions == [(HART, GAME_DAY, "available")]        # what a swap made on his claim hears
    # Tomorrow's verdict goes the same way in the same tick: the live prices read it today.
    james = verdict(JAMES, wednesday)
    assert (james.verdict, james.previous_verdict, james.decided_by) == ("available", "out", None)
    # The claims stay in the log, and the report answers none of them (the Knicks filed nothing).
    assert off.result.records_processed == 1 and (HART, "news_claim", "out") in reports(HART) and not off.failures
    updated = aware(james.updated_at)
    quiet = night.tick("2026-10-27T17:34:00", sources=REPORT)
    assert quiet.result.records_processed == 0 and verdict(HART).verdict == "available"
    assert aware(verdict(JAMES, wednesday).updated_at) == updated     # once is enough

    # Live again: a verdict follows the claims the next time something touches the player.
    monkeypatch.setattr(settings, "news_claims_live", True)
    claim(HART, "out", "2026-10-27T17:40:00")
    assert (verdict(HART).verdict, verdict(HART).decided_by) == ("out", "news_claim")


# ---- when a verdict moved, for its source's flow ------------------------------------------


def moved(pid: int, day: date = GAME_DAY) -> tuple[Optional[datetime], Optional[datetime]]:
    row = verdict(pid, day)
    return row.moved_at, row.news_at


def test_a_verdict_says_when_it_last_moved_by_the_databases_clock(night):
    night.injuries = [listed(TATUM, reason="Ankle"), listed(HART, "day_to_day", reason="Hamstring")]
    ((before,),) = db.execute_sql("SELECT clock_timestamp()").fetchall()
    night.tick("2026-10-27T16:00:00", sources=("espn_injuries",))
    went_out, news = moved(TATUM)
    assert before < aware(went_out) and news == went_out                 # not the run's own clock, frozen here

    # A new blurb writes the row again and moves nothing; a new date for his return moves prices, and is no news
    night.injuries[0] = listed(TATUM, reason="Ankle", written="2026-10-27T17:00:00", detail="He was in a boot.")
    night.tick("2026-10-27T17:00:00", sources=("espn_injuries",))
    assert verdict(TATUM).detail == "He was in a boot." and moved(TATUM) == (went_out, news)
    night.injuries[0] = listed(TATUM, reason="Ankle", written="2026-10-27T17:00:00", detail="He was in a boot.",
                               returns=date(2026, 11, 20))
    night.tick("2026-10-27T17:10:00", sources=("espn_injuries",))
    back_later, news_then = moved(TATUM)
    assert back_later > went_out and news_then == news

    # Whoever writes the next change stamps it too
    claim(TATUM, "available", "2026-10-27T18:00:00")
    assert moved(TATUM)[0] > back_later and moved(TATUM)[0] == moved(TATUM)[1]


def test_another_day_on_espns_list_moves_prices_whoever_ruled_him_out(night):
    november, december = date(2026, 11, 20), date(2026, 12, 20)
    night.report = nba_report("2026-10-27T13:30", filed("NYK", line(HART)), filed("BOS", line(TATUM, "questionable")))
    night.injuries = [listed(HART, returns=november), listed(TATUM, "day_to_day", returns=november)]
    night.tick("2026-10-27T17:32:00", sources=("espn_injuries", *REPORT))
    first, news = moved(HART)
    assert verdict(HART).decided_by == "nba_report"

    night.injuries = [listed(HART, returns=december), listed(TATUM, "day_to_day", returns=december)]
    was = moved(TATUM)
    night.tick("2026-10-27T17:42:00", sources=("espn_injuries",))
    assert moved(HART)[0] > first and moved(HART)[1] == news     # no news: he is as out as he was
    assert moved(TATUM) == was                                   # a day beside a softer word is not priced

    # the next date's first list says the same again, and then another day
    wednesday = GAME_DAY + timedelta(days=1)
    night.tick("2026-10-28T11:00:00", sources=("espn_injuries",))
    again = moved(HART, wednesday)[0]
    night.injuries = [listed(HART, returns=november)]
    night.tick("2026-10-28T11:10:00", sources=("espn_injuries",))
    assert moved(HART, wednesday)[0] > again


def test_tomorrows_verdict_has_moved_today_and_is_news_tomorrow(night):
    wednesday = GAME_DAY + timedelta(days=1)
    _game("0022600110", wednesday, "LAL", "NYK", time(22, 0))
    night.report = nba_report(
        "2026-10-27T17:30",
        filed("NYK", line(HART, "out"), game=("NYK", "LAL"), day=wednesday),
        filed("LAL", submitted=False, game=("NYK", "LAL"), day=wednesday),
    )
    night.tick("2026-10-27T21:32:00", sources=REPORT)
    reported, news = moved(HART, wednesday)
    assert reported is not None and news is None
    night.report = None
    night.tick("2026-10-28T10:02:00", sources=REPORT)                    # Wednesday's first run
    assert moved(HART, wednesday)[0] == reported and moved(HART, wednesday)[1] > reported


def test_a_dates_first_verdict_is_the_first_word_on_that_game(night):
    _game("0022600090", GAME_DAY - timedelta(days=2), "BOS", "NYK", time(19, 0))
    night.injuries = [listed(TATUM, reason="Ankle", written="2026-10-25T14:00:00")]
    night.fantasy = fantasy(tatum="OUT", brunson="OUT", hart="ACTIVE")
    night.tick("2026-10-25T16:00:00", sources=("espn_injuries", "espn_fantasy"))

    # Out of Sunday's game, and out of Tuesday's: prices stopped reading Sunday's when it was played
    night.tick("2026-10-27T16:00:00", sources=("espn_injuries",))
    assert verdict(TATUM).previous_verdict == "out"
    out_again, news = moved(TATUM)
    assert out_again is not None and news is None
    # ESPN fantasy's OUT is Sunday's, still standing until ESPN looks at him again
    night.tick("2026-10-27T16:10:00", sources=("espn_fantasy",))
    assert (verdict(BRUNSON).verdict, verdict(BRUNSON).decided_by) == ("out", "espn_fantasy")
    assert moved(BRUNSON) == (None, None) and moved(TATUM) == (out_again, None)

    # Another source says it of Tuesday's game too
    night.injuries.append(listed(BRUNSON, reason="Wrist", written="2026-10-27T16:15:00"))
    night.tick("2026-10-27T16:20:00", sources=("espn_injuries",))
    assert verdict(BRUNSON).decided_by == "espn_injuries" and moved(BRUNSON)[0] is not None


def test_the_reports_first_word_on_a_player_moves_prices_though_his_verdict_stands(night):
    night.injuries = [listed(TATUM, reason="Ankle")]
    night.tick("2026-10-27T16:00:00", sources=("espn_injuries",))
    first = moved(TATUM)[0]

    # Boston files: whoever is not on its report is cleared, which is read of the whole team
    night.report = nba_report("2026-10-27T13:30", filed("BOS", line(TATUM, "out")))
    night.tick("2026-10-27T17:32:00", sources=REPORT)
    filed_at = moved(TATUM)[0]
    assert verdict(TATUM).verdict == "out" and filed_at > first
    night.report = nba_report("2026-10-27T14:30", filed("BOS", line(TATUM, "out")))
    night.tick("2026-10-27T18:32:00", sources=REPORT)
    assert moved(TATUM)[0] == filed_at


# ---- the write lock ---------------------------------------------------------------------


@pytest.fixture
def rival(integration_db):
    """A second database session, standing in for the live-stats pipeline's."""
    conn = psycopg2.connect(settings.database_url)
    conn.autocommit = True
    yield conn
    conn.close()


def _try_write_lock(conn) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_xact_lock(%s, %s)", (NAMESPACE, lock_key(WRITE_LOCK)))
        return cur.fetchone()[0]


def test_writes_hold_the_availability_lock_until_they_commit(rival):
    with write_transaction():
        assert _try_write_lock(rival) is False
    # Transaction-scoped: gone with the commit, never left on the pooled connection.
    assert _try_write_lock(rival) is True
