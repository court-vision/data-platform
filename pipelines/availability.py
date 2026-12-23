"""
Availability pipeline: who is out, doubtful or available for each game, from
every free source, as one verdict per player and date
(docs/NEWS_AND_INJURY_PIPELINES_PLAN.md § 2).

gofer's `availability` job asks every 2 minutes. The route decides from
the clock and the date's nba.games which sources are due (`due_sources`) and
skips the tick, with no run row, when none is:

    espn_injuries  ESPN's league-wide injury list (extractors/espn_injuries.py):
                   every 10 minutes, and every tick from 90 minutes before any
                   tip until that tip (the plan's 3 minutes, on a 2-minute tick)
    espn_fantasy   ESPN fantasy's injuryStatus for ~1,500 players (the
                   ownership pipeline's call): every 15 minutes on a game day
                   from 11 AM ET, hourly otherwise
    nba_boxscore   a game's live box score from 35 minutes before its tip until
                   the tip, every tick (it is not up before about 30): its
                   inactive list is the one final source, though no game the
                   spike watched flagged anyone before the tip. From the tip
                   the live-stats pipeline reads the same
                   box score every poll and hands it here (`record_boxscore`),
                   which is also how DNPs reach the post-game view.

    nba_report     the NBA's official injury report (extractors/nba_injury_report.py),
                   a new PDF each quarter hour: read once per stamp, on the
                   first tick after it, while there is a game today or
                   tomorrow. It is the one source with all five words, and it
                   gives them per game for today's games and tomorrow's, so its
                   rows and the verdicts they resolve to are written under each
                   game's own date: tomorrow's verdict exists from the evening
                   before. A player it named for a game and no longer does, on
                   a team whose list it carries, gets an `available` row. So
                   does one listed for his team's last game when its list for
                   this one names nobody at all.

    news_claim     not polled here: the news-claims pipeline hands over what a
                   stored news item says about a player's next game
                   (`record_claims`), one row per item, under the game's own
                   date. News can be days ahead of the report, so a claim
                   stands until the team answers it: the report gives a player
                   it leaves off an `available` row once his team's list has
                   changed since the claim (`answered_claims`).
                   NEWS_CLAIMS_LIVE=false stops the rows, and the next tick
                   takes the stored ones out of the verdicts, today's and
                   those of the days ahead.

Each poll is compared with what that source last said about the player that
date: a report row (nba.availability_reports) is written only when its status,
reason or wording changed, so a quiet poll writes nothing. ESPN's lists name only the
hurt, so a player a list stops naming gets an `available` report; that is the
only healthy row an ESPN source writes. A report row keeps the stamp of the
report that first read that way, which is the time the resolver weighs it by. Every player with a new report is
re-resolved (pipelines/transformers/availability.py) into his
nba.player_availability row. The writes run under one transaction-scoped
advisory lock, so this pipeline and live-stats never interleave a read of the
latest reports with the writes that depend on it.

A verdict change the late-scratch swap answers (out, doubtful or available, for
a game of the run's own date that has not tipped; build step 3b) is recorded once
as one verdict.reaction event per run (ops.emit_event; the "One trigger runner:
cron-runner" plan, step 2). A verdict the report wrote for tomorrow's game is
recorded by the first run of that game's own date, if it differs from his last
game's (`written_ahead`). gofer sends the event to the backend's
late-scratch job, which plans the one swap the change calls for on every team
whose Late scratches level is notify or act, makes it at act, and emails the
owner of each team it swapped or suggested a swap on; and to Dime's events
job, which records the change on the teams Dime runs that roster the player and
starts a check-in about them. Which changes count is this run's decision, so it
records the event itself rather than through a table trigger. It records it in
the transaction that writes the verdicts, so a verdict never moves without its
event: when the event cannot be recorded nothing of the write is kept, the run
fails, and the next one reads the sources again and writes both. (Until step 2
this run posted each change to the backend and sent the emails itself.)

Each verdict row also says when it last moved for what prices are read from
(`moved_at`; the first word on a game is one, though it repeats his last game's:
`_moved`) and when a change of it was last news on its own date (`news_at`,
migration 0083). The availability source's flow (services/source_flow.py) reads
what changed from the two, whichever run wrote it, and passes it on.

nba.player_injuries keeps its readers: each run copies the date's verdicts
there (`write_injuries_compat`, settings.availability_writes_injuries), which
gives off days and the offseason a status. This run is that table's only
writer: the PRE_GAME espn_injury_status pipeline, which wrote it once a game
day from ESPN fantasy alone, ran beside it from 2026-11-03 and was retired
2026-12 (decision 9). The Freshness page still holds the table to that
pipeline's cadence (services/freshness_service.py, `SIDE_TABLES`).

Counters: records = report rows written. Skipped = an entry matched to no NBA
player, a box score or a report not up yet, a report row that made no sense.
Failed = a source that could not be read (or a report laid out in a way the
parser does not know), or late scratches that could not be recorded; the run
goes on with the others.
"""

from __future__ import annotations

import json
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timedelta, timezone
from typing import Collection, Iterable, Iterator, Mapping, Optional, Sequence

from core.locks import NAMESPACE, lock_key
from cv_core.nba_calendar import DAY_ROLLOVER_HOUR_ET, nba_date_et
from core.settings import settings
from db.base import db
from cv_core.db.models.nba import (
    AvailabilityReport,
    Game,
    Player,
    PlayerAvailability,
    PlayerInjury,
    PlayerProfile,
)
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.extractors.espn import ESPNExtractor
from pipelines.extractors.espn_injuries import ESPNInjuriesExtractor, EspnInjury
from pipelines.extractors.nba_api import NBAApiExtractor
from pipelines.extractors.nba_injury_report import (
    REPORT_EVERY,
    InjuryReport,
    NbaInjuryReportExtractor,
    ReportLayoutError,
    ReportTeam,
    parse_injury_report,
    report_stamp,
)
from pipelines.transformers import normalize_name
from pipelines.transformers.availability import (
    CONFIDENCE,
    ET,
    INJURY_LABELS,
    BoxPlayer,
    GameContext,
    Report,
    SOURCE_RANK,
    StoredVerdict,
    Verdict,
    boxscore_players,
    boxscore_tipped,
    fantasy_status,
    is_reaction_event,
    next_row,
    resolve,
    should_record,
    team_day_words,
)
from services.live_projection_inputs import COACH, LAST_GAME_WITHIN, LISTED

# ---- when each source is due ----------------------------------------------------------

# gofer fires `availability` at every even minute (*/2 * * * *). The slot
# rule below assumes it: change both together.
TICK_MINUTES = 2
INJURIES_EVERY = 10
INJURIES_PRE_TIP = timedelta(minutes=90)
FANTASY_GAME_DAY_EVERY = 15
FANTASY_EVERY = 60
FANTASY_GAME_DAY_FROM = time(11, 0)
# How long before its tip a game's box score is read. The spike (plan § 6.1)
# found the live box score 403s until 25 to 31 minutes before the tip (four
# games on 2026-11-01; 28 to 30 in the 2026-10-15 preseason) and lists the
# starters from 21 to 25. It flagged no one INACTIVE before the tip, or up to 9
# minutes after it, on either night. So the window only has to cover the part
# of the hour the box score can be read: 35 minutes is the earliest lift seen
# plus two ticks, where the plan's 100 spent about 35 reads a game on 403s.
BOXSCORE_PRE_TIP = timedelta(minutes=35)
# A report's file is up four to nine seconds after its stamp (Last-Modified on
# eleven of them, Dec 3-5 2026). A stamp is looked for once it is this old, so
# the tick that fires on the quarter hour does not ask for a file not there yet.
REPORT_UP_AFTER = timedelta(seconds=30)

# The newest report stamp this process has read and written. A report is a
# whole snapshot, so only the newest matters; after a restart the first tick
# reads the current one again and writes nothing it already has.
_report_read: Optional[datetime] = None


def report_read() -> Optional[datetime]:
    return _report_read


def mark_report_read(stamp: Optional[datetime]) -> None:
    global _report_read
    _report_read = stamp


def _slot_due(now_et: datetime, every: int) -> bool:
    """True on the one tick in each `every`-minute slot of the ET day.

    With a tick every TICK_MINUTES, exactly one tick lands in the first
    TICK_MINUTES of a slot (every 15: :00, :16, :30, :46). A tick the runner
    skips costs that slot's poll; the next slot polls again.
    """
    return (now_et.hour * 60 + now_et.minute) % every < TICK_MINUTES


@dataclass(frozen=True)
class SlateGame:
    game_id: str
    home: str
    away: str
    tip: Optional[datetime]  # aware, ET; None while nba.games has no start time

    def opponent(self, team: str) -> str:
        return self.away if team == self.home else self.home


# How far ahead an off day looks for a team's next game (the All-Star break is the longest gap)
NEXT_GAME_REACH = timedelta(days=8)


@dataclass(frozen=True)
class NextGame:
    """A team's next game after an off day."""

    game_date: date
    game_id: str
    opponent: str


@dataclass(frozen=True)
class Slate:
    """One NBA date's games, as nba.games has them, and each team's next game after it."""

    game_date: date
    games: tuple[SlateGame, ...] = ()
    next_games: Mapping[str, NextGame] = field(default_factory=dict)

    @classmethod
    def load(cls, game_date: date) -> "Slate":
        """Blocking DB: two reads of nba.games."""
        rows = (
            Game.select(Game.game_id, Game.home_team, Game.away_team, Game.start_time_et)
            .where(Game.game_date == game_date)
            .order_by(Game.game_id)
        )
        later = (
            Game.select(Game.game_id, Game.game_date, Game.home_team, Game.away_team)
            .where((Game.game_date > game_date) & (Game.game_date <= game_date + NEXT_GAME_REACH))
            .order_by(Game.game_date, Game.game_id)
        )
        next_games: dict[str, NextGame] = {}
        for g in later:
            for team, opponent in ((g.home_team_id, g.away_team_id), (g.away_team_id, g.home_team_id)):
                next_games.setdefault(team, NextGame(g.game_date, g.game_id, opponent))
        return cls(game_date, tuple(
            SlateGame(
                game_id=g.game_id,
                home=g.home_team_id,
                away=g.away_team_id,
                tip=datetime.combine(game_date, g.start_time_et, tzinfo=ET) if g.start_time_et else None,
            )
            for g in rows
        ), next_games)

    def game_of(self, team: Optional[str]) -> Optional[SlateGame]:
        return next((g for g in self.games if team in (g.home, g.away)), None) if team else None

    @property
    def games_tomorrow(self) -> bool:
        """Whether any team plays the day after this date."""
        tomorrow = self.game_date + timedelta(days=1)
        return any(g.game_date == tomorrow for g in self.next_games.values())

    def by_id(self, game_id: Optional[str]) -> Optional[SlateGame]:
        return next((g for g in self.games if g.game_id == game_id), None) if game_id else None

    def context(self, team: Optional[str], *, game_id: Optional[str] = None) -> GameContext:
        """What the resolver needs about this player's game on the date.

        `game_id` is the box score's, for a game nba.games does not have (an
        unscheduled playoff round): the player has that game, opponent unknown.
        On a date his team is off, the context carries its next game, the one a
        blurb written that day is about.
        """
        game = self.game_of(team)
        if game is None:
            if game_id is not None:
                return GameContext(self.game_date, has_game=True, game_id=game_id)
            ahead = self.next_games.get(team) if team else None
            return GameContext(self.game_date, has_game=False, next_game=None if ahead is None else GameContext(
                ahead.game_date, has_game=True, game_id=ahead.game_id, day_words=team_day_words(ahead.opponent),
            ))
        return GameContext(
            self.game_date, has_game=True, game_id=game.game_id,
            day_words=team_day_words(game.opponent(team)),
        )

    def tipped(self, game_id: Optional[str], now: datetime) -> bool:
        """Whether the game has tipped; a game we cannot place in time counts as tipped."""
        game = self.by_id(game_id)
        return game is None or game.tip is None or now >= game.tip


@dataclass(frozen=True)
class Due:
    """What one tick polls."""

    espn_injuries: bool = False
    espn_fantasy: bool = False
    boxscore_games: tuple[str, ...] = ()
    nba_report: bool = False

    @property
    def any(self) -> bool:
        return self.espn_injuries or self.espn_fantasy or self.nba_report or bool(self.boxscore_games)

    def options(self) -> dict:
        """As the pipeline's run options."""
        return {
            "sources": [s for s, on in (("espn_injuries", self.espn_injuries),
                                        ("espn_fantasy", self.espn_fantasy),
                                        ("nba_report", self.nba_report)) if on],
            "boxscore_games": list(self.boxscore_games),
        }

    @classmethod
    def from_options(cls, options: Mapping) -> Optional["Due"]:
        """The due set the route passed, or None for a run started without one."""
        if "sources" not in options:
            return None
        sources = set(options.get("sources") or ())
        return cls(
            espn_injuries="espn_injuries" in sources,
            espn_fantasy="espn_fantasy" in sources,
            boxscore_games=tuple(options.get("boxscore_games") or ()),
            nba_report="nba_report" in sources,
        )


def report_due(now: datetime, slate: Slate, last_read: Optional[datetime]) -> bool:
    """Whether the NBA's report has a stamp not read yet: pure.

    It lists today's games and tomorrow's, so it is read only while there is
    one; the newest stamp is due once, from `REPORT_UP_AFTER` past it, and
    stays due until it has been read (`last_read`).
    """
    if not (slate.games or slate.games_tomorrow):
        return False
    return last_read is None or report_stamp(now - REPORT_UP_AFTER) > last_read


def due_sources(now: datetime, slate: Slate) -> Due:
    """The plan's due rules (§ 2) for a tick at `now`: pure, from the clock and the slate.
    The NBA's report is due by what has been read of it (`report_due`), which `due_now` adds."""
    now_et = now.astimezone(ET)
    tips = [g.tip for g in slate.games if g.tip is not None]
    pre_tip = any(tip - INJURIES_PRE_TIP <= now_et < tip for tip in tips)
    fantasy_every = (
        FANTASY_GAME_DAY_EVERY if slate.games and now_et.time() >= FANTASY_GAME_DAY_FROM else FANTASY_EVERY
    )
    return Due(
        espn_injuries=pre_tip or _slot_due(now_et, INJURIES_EVERY),
        espn_fantasy=_slot_due(now_et, fantasy_every),
        boxscore_games=tuple(
            g.game_id for g in slate.games
            if g.tip is not None and g.tip - BOXSCORE_PRE_TIP <= now_et < g.tip
        ),
    )


def poll_everything(now: datetime, slate: Slate) -> Due:
    """The dashboard's Run: every source, and the box score of every game not yet tipped.
    Of the NBA's report that is the newest stamp, if it has not been read."""
    now_et = now.astimezone(ET)
    return Due(
        espn_injuries=True,
        espn_fantasy=True,
        boxscore_games=tuple(g.game_id for g in slate.games if g.tip is None or now_et < g.tip),
        nba_report=True,
    )


def due_now(force: bool = False, now: Optional[datetime] = None) -> Due:
    """What this tick should poll. Blocking DB (one read of nba.games)."""
    now = now or datetime.now(timezone.utc)
    slate = Slate.load(nba_date_et(now))
    if force:
        return poll_everything(now, slate)
    report = settings.availability_reads_nba_report and report_due(now, slate, report_read())
    return replace(due_sources(now, slate), nba_report=report)


# ---- who is who ------------------------------------------------------------------------


@dataclass
class PlayerIndex:
    """ESPN ids and names to NBA ids, and each player's current team."""

    by_espn_id: dict[int, int] = field(default_factory=dict)
    by_name: dict[str, int] = field(default_factory=dict)
    team_of: dict[int, str] = field(default_factory=dict)
    namesakes: dict[str, tuple[int, ...]] = field(default_factory=dict)

    @classmethod
    def load(cls) -> "PlayerIndex":
        """Blocking DB. Names are current players' only, and a name two of them
        share maps to neither; `namesakes` keeps those, for a source that
        also says which team he is on.

        The keys are folded with `normalize_name`, as every lookup's name is:
        nba.players keeps a name's accents in `name_normalized` ("nikola jokić"),
        and the NBA's report, ESPN and the news feeds mostly write none."""
        by_espn_id = {
            p.espn_id: p.id
            for p in Player.select(Player.id, Player.espn_id).where(Player.espn_id.is_null(False))
        }
        names: dict[str, list[int]] = {}
        for p in Player.select(Player.id, Player.name_normalized).where(Player.in_play()):
            if p.name_normalized:
                names.setdefault(normalize_name(p.name_normalized), []).append(p.id)
        team_of = {
            row.player_id: row.team_id
            for row in PlayerProfile.select(PlayerProfile.player, PlayerProfile.team)
            .where(PlayerProfile.team.is_null(False))
        }
        return cls(
            by_espn_id,
            {n: ids[0] for n, ids in names.items() if len(ids) == 1},
            team_of,
            {n: tuple(ids) for n, ids in names.items() if len(ids) > 1},
        )

    def match(self, espn_id: Optional[int], name: Optional[str]) -> Optional[int]:
        """The NBA id for an ESPN player: by ESPN id, else by name."""
        if espn_id is not None and espn_id in self.by_espn_id:
            return self.by_espn_id[espn_id]
        return self.by_name.get(normalize_name(name)) if name else None

    def match_listed(self, name: str, listed_as: str, team: Optional[str]) -> Optional[int]:
        """The NBA id for a line of the NBA's report, which gives a name and a team.

        By name. Of two current players who share it, the one on that team. And a
        name nba.players writes family name first ("Yang Hansen", which the report
        lists as "Yang, Hansen"): the listed order, for a player on that team.
        """
        key = normalize_name(name)
        if key in self.by_name:
            return self.by_name[key]
        on_team = [pid for pid in self.namesakes.get(key, ()) if team and self.team_of.get(pid) == team]
        if len(on_team) == 1:
            return on_team[0]
        as_listed = self.by_name.get(normalize_name(" ".join(listed_as.replace(",", " ").split())))
        if as_listed is not None and team and self.team_of.get(as_listed) == team:
            return as_listed
        return None


# ---- the report log --------------------------------------------------------------------

_REPORT_COLUMNS = (
    "player_id, source, status, reason, detail, game_id, expected_return, "
    "source_time, observed_at, confidence"
)
# The latest row per (player, source) on a date: what `should_record` compares with.
LATEST_REPORTS_SQL = f"""
    SELECT DISTINCT ON (player_id, source) {_REPORT_COLUMNS}
    FROM nba.availability_reports
    WHERE game_date = %s AND source = ANY(%s)
    ORDER BY player_id, source, observed_at DESC, id DESC
"""
REPORTS_FOR_SQL = f"""
    SELECT {_REPORT_COLUMNS}
    FROM nba.availability_reports
    WHERE game_date = %s AND player_id = ANY(%s)
"""
_REASON_MAX = 100  # nba.availability_reports.reason is varchar(100)


def _aware(value: Optional[datetime]) -> Optional[datetime]:
    """timestamptz comes back aware; a timestamp column (tests' tables) does not."""
    if value is None or value.tzinfo is not None:
        return value
    return value.replace(tzinfo=timezone.utc)


def _reason(text: Optional[str]) -> Optional[str]:
    return text[:_REASON_MAX] if text else None


def _stored_report(row: Sequence) -> tuple[int, Report]:
    (player_id, source, status, reason, detail, game_id, expected_return,
     source_time, observed_at, confidence) = row
    return player_id, Report(
        source=source, status=status, observed_at=_aware(observed_at),
        source_time=_aware(source_time), game_id=game_id, reason=reason, detail=detail,
        expected_return=expected_return, confidence=confidence,
    )


class LatestReports:
    """What each source last said about each player on one date, as stored."""

    def __init__(self, reports: Optional[Mapping[tuple[int, str], Report]] = None):
        self._by_key: dict[tuple[int, str], Report] = dict(reports or {})

    @classmethod
    def load(cls, game_date: date, sources: Iterable[str] = SOURCE_RANK) -> "LatestReports":
        """Blocking DB."""
        rows = db.execute_sql(LATEST_REPORTS_SQL, (game_date, list(sources))).fetchall()
        return cls({(pid, report.source): report for pid, report in map(_stored_report, rows)})

    def get(self, player_id: int, source: str) -> Optional[Report]:
        return self._by_key.get((player_id, source))

    def put(self, player_id: int, report: Report) -> None:
        self._by_key[(player_id, report.source)] = report

    def of(self, source: str) -> dict[int, Report]:
        return {pid: report for (pid, s), report in self._by_key.items() if s == source}


@dataclass(frozen=True)
class Observation:
    """One source's word on one player, before the log decides whether it is news."""

    player_id: int
    report: Report
    team: Optional[str] = None  # NBA tricode, when the source says (the box score, ESPN's list)
    news_item_id: Optional[int] = None  # the stored news item a claim was read from
    # Written even when it repeats that source's last row for him: a second news item
    # that says the same, or the report leaving him off again after newer news. When it
    # was said again is what the resolver weighs.
    restates: bool = False


# ESPN leaves a team with nobody hurt off its list, so a player whose whole team
# is missing may only have been dropped with a short list. From this many teams
# up, the list is taken as whole and anyone it stops naming is healthy.
WHOLE_LIST_TEAMS = 20


def espn_injury_observations(
    entries: Sequence[EspnInjury],
    latest: Mapping[int, Report],
    index: PlayerIndex,
    now: datetime,
    skips: Counter,
) -> list[Observation]:
    """ESPN's list as observations: one per listed player, and an `available` one
    for each player it named earlier today and no longer does.

    A player listed under a word we do not know (`status` None) is still named,
    so he is not dropped to healthy; the entry itself is counted, not stored.
    """
    observations: list[Observation] = []
    listed: set[int] = set()
    for entry in entries:
        player_id = index.match(entry.espn_id, entry.name)
        if player_id is None:
            skips["unmatched_player"] += 1
            continue
        if player_id in listed:
            continue
        listed.add(player_id)
        if entry.status is None:
            skips["espn_injuries_unknown_status"] += 1
            continue
        observations.append(Observation(player_id, Report(
            source="espn_injuries",
            status=entry.status,
            observed_at=now,
            source_time=entry.source_time,
            reason=_reason(entry.reason),
            detail=entry.detail,
            expected_return=entry.expected_return,
        ), team=entry.team))

    teams_listed = {entry.team for entry in entries if entry.team}
    whole_list = len(teams_listed) >= WHOLE_LIST_TEAMS
    for player_id, report in latest.items():
        if player_id in listed or report.status == "available":
            continue
        team = index.team_of.get(player_id)
        if not whole_list and team not in teams_listed:
            skips["espn_injuries_team_missing"] += 1
            continue
        observations.append(Observation(
            player_id, Report(source="espn_injuries", status="available", observed_at=now), team=team,
        ))
    return observations


def fantasy_observations(
    players: Mapping[str, dict],
    latest: Mapping[int, Report],
    index: PlayerIndex,
    now: datetime,
    skips: Counter,
) -> list[Observation]:
    """ESPN fantasy's statuses (ESPNExtractor.get_player_data: normalized name ->
    espn_id, injured, injury_status) as observations. Healthy is the default, so a
    healthy player is observed only when he was not healthy earlier today."""
    observations: list[Observation] = []
    seen: set[int] = set()
    for name, info in players.items():
        raw = info.get("injury_status")
        status = fantasy_status(bool(info.get("injured")), raw)
        if status is None:
            skips["espn_fantasy_unknown_status"] += 1
            continue
        player_id = index.match(info.get("espn_id"), name)
        if player_id is None:
            if status != "available":
                skips["unmatched_player"] += 1
            continue
        if player_id in seen:
            continue
        seen.add(player_id)
        if status == "available":
            earlier = latest.get(player_id)
            if earlier is None or earlier.status == "available":
                continue
        observations.append(Observation(player_id, Report(
            source="espn_fantasy",
            status=status,
            observed_at=now,
            reason="Suspension" if str(raw or "").upper() == "SUSPENSION" else None,
        )))
    return observations


def report_observations(
    teams: Sequence[ReportTeam],
    issued_at: datetime,
    latest: Mapping[int, Report],
    index: PlayerIndex,
    slate: Slate,
    now: datetime,
    skips: Counter,
    claims: Optional["StandingClaims"] = None,
    last_game: Collection[int] = (),
) -> list[Observation]:
    """One date's part of the NBA's report (`InjuryReport.on`) as observations: one
    per listed player, an `available` one for each player the report named for
    this date earlier and no longer does, and one for each player a news claim
    named whom the team has since left off its list (`answered_claims`).

    A list that names nobody leaves no row, so nothing would say the team filed
    it. Each player listed for his team's last game (`last_game`,
    `listed_last_game`) gets an `available` row then: his team has cleared him.

    A team is taken off the list only by a report that carries its list: one
    with a block of its own that is not NOT YET SUBMITTED, or, having no block,
    the other side of a game the report lists (a team with nobody to report has
    no row). A game the report no longer lists says nothing: the report drops a
    date's games at midnight Eastern. Nor does a game with a block whose team
    name fits neither side (whose players those are is unknown, so neither
    side's are cleared), or one nba.games has differently: a team it has in
    another game that date is not written at all, since the line is about a
    game we cannot attach it to.

    Each row carries the report's own stamp as its `source_time`. The log keeps
    a row only when it differs from the last, so the stored stamp is the first
    report that read that way: when the team said it.
    """
    observations: list[Observation] = []
    listed: set[int] = set()
    sides: set[str] = set()
    unsettled: set[str] = set()      # teams whose list this report does not settle
    changed: set[str] = set()        # teams with a line this report reads differently
    naming: set[str] = set()         # teams whose list names someone we know
    for block in teams:
        matchup = {block.away, block.home}
        sides |= matchup
        elsewhere = {t for t in matchup if (g := slate.game_of(t)) is not None and {g.home, g.away} != matchup}
        unsettled |= elsewhere
        if block.team is None:
            skips["nba_report_unknown_team"] += 1
            unsettled |= matchup
            continue
        if block.team in elsewhere:
            skips["nba_report_other_game"] += 1
            continue
        if not block.submitted:
            unsettled.add(block.team)
            continue
        game = slate.game_of(block.team)
        for entry in block.entries:
            player_id = index.match_listed(entry.name, entry.listed_as, block.team)
            if player_id is None:
                skips["nba_report_unmatched_player"] += 1
                continue
            if player_id in listed:
                continue
            listed.add(player_id)
            naming.add(block.team)
            if entry.status is None:
                skips["nba_report_unknown_status"] += 1
                continue
            line = Report(
                source="nba_report",
                status=entry.status,
                observed_at=now,
                source_time=issued_at,
                game_id=game.game_id if game else None,
                reason=_reason(entry.reason),
                detail=entry.detail,
            )
            if should_record(latest.get(player_id), line):
                changed.add(block.team)
            observations.append(Observation(player_id, line, team=block.team))

    carried = sides - unsettled
    dropped: set[int] = set()
    for player_id, report in latest.items():
        if player_id in listed or report.status == "available":
            continue
        team = index.team_of.get(player_id)
        if team not in carried:
            continue
        dropped.add(player_id)
        changed.add(team)
        observations.append(Observation(player_id, Report(
            source="nba_report", status="available", observed_at=now, source_time=issued_at,
            game_id=report.game_id,
        ), team=team))
    empty = carried - naming - {index.team_of.get(player_id) for player_id in latest}
    cleared = {pid for pid in last_game if index.team_of.get(pid) in empty}
    for player_id in sorted(cleared):
        team = index.team_of[player_id]
        game = slate.game_of(team)
        observations.append(Observation(player_id, Report(
            source="nba_report", status="available", observed_at=now, source_time=issued_at,
            game_id=game.game_id if game else None,
        ), team=team))
    if claims is not None:
        observations += answered_claims(
            claims, issued_at, latest, index, slate.game_date, now,
            named=listed | dropped | cleared, carried=carried, changed=changed,
        )
    return observations


# The report lists a date's games from midnight Eastern of the day before (today's
# games and tomorrow's), so no team's list for a date is older than that.
def report_opens(game_date: date) -> datetime:
    return datetime.combine(game_date - timedelta(days=1), time(0), tzinfo=ET)


_CLAIMS_SQL = f"""
    SELECT {_REPORT_COLUMNS}
    FROM nba.availability_reports
    WHERE game_date = %s AND source = 'news_claim'
"""
# When each team's list on the report last changed, for one date: the newest stamp among
# its players' lines (a status, or the report's own "Available" with its reason) and the
# rows that took a listed player off. The report's answers to claims are `available` rows
# too, with nothing before them or another `available`: they are the report repeating a
# list, not a team changing one, and do not count.
_LISTS_CHANGED_SQL = """
    SELECT p.team_id, MAX(r.source_time)
    FROM (
        SELECT player_id, status, reason, detail, source_time,
               LAG(status) OVER (PARTITION BY player_id ORDER BY observed_at, id) AS said_before
        FROM nba.availability_reports
        WHERE game_date = %s AND source = 'nba_report'
    ) r
    JOIN nba.player_profiles p ON p.player_id = r.player_id AND p.team_id IS NOT NULL
    WHERE r.source_time IS NOT NULL
      AND (r.status <> 'available' OR r.reason IS NOT NULL OR r.detail IS NOT NULL
           OR COALESCE(r.said_before, 'available') <> 'available')
    GROUP BY p.team_id
"""


@dataclass(frozen=True)
class StandingClaims:
    """What the news says about one date's games, for the report to answer: each
    player's newest claim, and when each team's list on the report last changed."""

    newest: Mapping[int, Report] = field(default_factory=dict)
    lists_changed: Mapping[str, datetime] = field(default_factory=dict)     # by NBA tricode

    @classmethod
    def load(cls, game_date: date, new: Iterable[tuple[int, Report]] = ()) -> "StandingClaims":
        """The date's claims in the log, with `new` ones about to join them. Blocking DB:
        one read, and a second when there is a claim. Read it inside the write
        transaction, as the latest reports are."""
        newest: dict[int, Report] = {}
        stored = map(_stored_report, db.execute_sql(_CLAIMS_SQL, (game_date,)).fetchall())
        for player_id, claim in (*stored, *new):
            held = newest.get(player_id)
            if held is None or (claim.when, claim.observed_at) > (held.when, held.observed_at):
                newest[player_id] = claim
        if not newest:
            return cls()
        lists_changed = {
            team: _aware(at) for team, at in db.execute_sql(_LISTS_CHANGED_SQL, (game_date,)).fetchall()
        }
        return cls(newest, lists_changed)


def answered_claims(
    claims: StandingClaims,
    issued_at: Optional[datetime],
    latest: Mapping[int, Report],
    index: PlayerIndex,
    game_date: date,
    now: datetime,
    *,
    named: set[int],
    carried: set[str],
    changed: set[str],
) -> list[Observation]:
    """The report's answer to news it does not repeat: an `available` row for each
    player a claim gave another status, whom his team has left off its list since.

    The report writes a row only for a player it names, or has named. A claim can
    be days ahead of it ("out at least a week", before the report lists the
    game), and nothing in the log would say so if he then got well and the team
    never listed him: the claim would be the latest word until the box score.

    "Since" is the team's doing, not the report's: a new file every quarter hour
    repeats a list the team may not have touched for hours, and news is often
    minutes ahead of the team's own filing (about one claim in ten, in the first
    graded days). So a claim is answered only once his team's list has changed
    after it (a line added, reworded or dropped, which is when the team last
    looked at it and still left him off), or when the claim is older than the
    report's listing of the game at all. The row is stamped with that change, so
    news written after it stands again, until the list changes once more.

    Not seen here: a team that files its first list for a game with nobody on it,
    after a claim written the same day or the day before. That leaves no line to
    date the list by, and the claim stands.

    `issued_at`: the stamp of the report being read, or None when none is: a claim
    is checked the same way as it is written to the log (`record_claims`), against
    what the log has of the report, since a note can reach us after the list it
    is about has changed.
    `named`: the players the report names or has just dropped. `carried`: the
    teams whose list it settles. `changed`: those with a line it reads anew.
    """
    opened = report_opens(game_date)
    answers: list[Observation] = []
    for player_id, claim in claims.newest.items():
        if player_id in named or claim.status == "available":
            continue
        team = index.team_of.get(player_id)
        if team not in carried:
            continue
        said = latest.get(player_id)
        if said is not None and said.when >= claim.when:
            continue        # the report has spoken about him since: the latest word decides
        list_changed = issued_at if team in changed else claims.lists_changed.get(team)
        if list_changed is not None and list_changed > claim.when:
            stamp = list_changed
        elif issued_at is not None and claim.when < opened:
            stamp = issued_at
        else:
            continue
        answers.append(Observation(player_id, Report(
            source="nba_report", status="available", observed_at=now, source_time=stamp,
            game_id=claim.game_id,
        ), team=team, restates=True))
    return answers


def standing_claims(game_date: date) -> Optional[StandingClaims]:
    """The date's news claims for the report to answer, or None while claims move no
    verdict. Blocking DB; call inside the write transaction."""
    return StandingClaims.load(game_date) if settings.news_claims_live else None


def unmatched_names(report: InjuryReport, index: PlayerIndex) -> list[str]:
    """The report's lines that match no player, as "Name (TEAM)", for the run's log."""
    return sorted({
        f"{entry.name} ({block.team})"
        for block in report.teams if block.team is not None
        for entry in block.entries
        if index.match_listed(entry.name, entry.listed_as, block.team) is None
    })


def newest_report(extractor: NbaInjuryReportExtractor, now: datetime,
                  last_read: Optional[datetime]) -> Optional[tuple[datetime, bytes]]:
    """The newest report not read yet, as its stamp and the PDF: the current
    quarter hour's, else the one before it (after a restart, or when the current
    one is late). None when neither is both newer than `last_read` and up.
    Raises what the fetch raises.
    """
    stamp = report_stamp(now - REPORT_UP_AFTER)
    for candidate in (stamp, stamp - REPORT_EVERY):
        if last_read is not None and candidate <= last_read:
            return None
        pdf = extractor.fetch(candidate)
        if pdf is not None:
            return candidate, pdf
    return None


def boxscore_observations(
    game_id: str,
    players: Sequence[BoxPlayer],
    tipped: bool,
    latest: Mapping[int, Report],
    now: datetime,
) -> list[Observation]:
    """A box score's list as observations.

    INACTIVE is news at any time. Before the tip an ACTIVE means nothing: the
    spike watched six games to the tip and none flagged anyone INACTIVE before
    it, so the pre-tip list is not the inactive list. A pre-tip ACTIVE is
    observed only to take back an INACTIVE.

    From the tip an ACTIVE is final, but only for a player who has been on the
    floor, or one the box score says was a coach's DNP. Teams must dress 13, so
    the active list carries hurt players: in the first dark week (Nov 4-9)
    twelve players ESPN had ruled out were listed ACTIVE with no reason, none
    played, and each one's verdict went final `available` (and Available into
    nba.player_injuries) at the first read after the tip. A listed player who
    has not played says nothing yet; he is news when he checks in.
    """
    observations: list[Observation] = []
    for p in players:
        if p.status == "active" and tipped and not (p.played or p.coach_dnp):
            continue
        if p.status == "active" and not tipped:
            earlier = latest.get(p.player_id)
            if earlier is None or earlier.status != "inactive":
                continue
        observations.append(Observation(p.player_id, Report(
            source="nba_boxscore",
            status=p.status,
            observed_at=now,
            game_id=game_id,
            reason=_reason(p.reason),
            detail=p.detail,
        ), team=p.team))
    return observations


# ---- writing ---------------------------------------------------------------------------

WRITE_LOCK = "availability_write"


@contextmanager
def write_transaction() -> Iterator[None]:
    """One transaction holding the availability write lock until it commits.

    This pipeline and live-stats both write the log and the verdicts; a read of
    the latest reports and the writes decided from it must not interleave with
    the other's. Transaction-scoped, so the lock can never ride a pooled
    connection past its transaction.
    """
    with db.atomic():
        db.execute_sql("SELECT pg_advisory_xact_lock(%s, %s)", (NAMESPACE, lock_key(WRITE_LOCK)))
        yield


@dataclass(frozen=True)
class VerdictChange:
    """A verdict row this write produced, and whether its verdict moved."""

    player_id: int
    verdict: str
    previous_verdict: Optional[str]
    decided_by: Optional[str]                # None: a claim's word withdrawn, with no other source (`_resolve_verdicts`)
    game_id: Optional[str]
    changed: bool
    reason: Optional[str] = None             # "Left Ankle; Sprain"
    changed_at: Optional[datetime] = None


@dataclass
class WriteResult:
    reports: int = 0                 # report rows written
    unknown_players: int = 0         # observations for an id nba.players does not have
    verdicts: list[VerdictChange] = field(default_factory=list)

    @property
    def changes(self) -> list[VerdictChange]:
        return [v for v in self.verdicts if v.changed]


_VERDICT_FIELDS = (
    "game_id", "verdict", "final", "decided_by", "reason", "detail", "expected_return",
    "confidence", "previous_verdict", "changed_at", "updated_at", "moved_at", "news_at",
)


def day_began(game_date: date) -> datetime:
    """When `game_date` became the run's own date (`nba_date_et`): 6 AM Eastern on it."""
    return datetime.combine(game_date, time(DAY_ROLLOVER_HOUR_ET), tzinfo=ET)


def decided_by(game_date: date, sources: Iterable[str]) -> set[int]:
    """The players whose verdict for `game_date` one of `sources` decided. With a
    source switched off (the NBA's report, the news claims) they are resolved again
    without it. Blocking DB."""
    sources = list(sources)
    if not sources:
        return set()
    return {
        row.player_id
        for row in PlayerAvailability.select(PlayerAvailability.player)
        .where((PlayerAvailability.game_date == game_date) & PlayerAvailability.decided_by.in_(sources))
    }


def claimed_ahead(game_date: date) -> dict[date, set[int]]:
    """The players whose verdict a news claim decided, for each date after `game_date`.
    With the claims back in shadow these are resolved again without them, as today's
    are (`decided_by`): the live prices read the days ahead too. Blocking DB."""
    ahead: dict[date, set[int]] = {}
    for row in PlayerAvailability.select(PlayerAvailability.game_date, PlayerAvailability.player).where(
        (PlayerAvailability.game_date > game_date) & (PlayerAvailability.decided_by == "news_claim")
    ):
        ahead.setdefault(row.game_date, set()).add(row.player_id)
    return ahead


def switched_off() -> list[str]:
    """The sources whose stored rows are kept out of the verdicts."""
    return [
        source for source, on in (("nba_report", settings.availability_reads_nba_report),
                                  ("news_claim", settings.news_claims_live))
        if not on
    ]


def written_ahead(game_date: date) -> set[int]:
    """The players whose verdict for `game_date` was last written before the date
    began: from the NBA's report, the evening before, and not looked at since.
    The date's first run resolves them (`write_observations`), which is when a
    change among them is news. Blocking DB."""
    began = day_began(game_date).astimezone(timezone.utc)
    return {
        row.player_id
        for row in PlayerAvailability.select(PlayerAvailability.player)
        .where((PlayerAvailability.game_date == game_date) & (PlayerAvailability.updated_at < began))
    }


def write_observations(
    game_date: date,
    observations: Sequence[Observation],
    *,
    latest: LatestReports,
    slate: Slate,
    now: datetime,
    run_id,
    team_of: Optional[Mapping[int, str]] = None,
    also: Iterable[int] = (),
) -> WriteResult:
    """Append the observations that are news, then re-resolve every player they
    touched, and those in `also`. Call inside `write_transaction()`, with `latest`
    read inside it."""
    result = WriteResult()
    known = _known_players({o.player_id for o in observations})
    teams: dict[int, str] = dict(team_of or {})
    rows: list[dict] = []
    named: set[int] = set()         # who the NBA's report names for the date for the first time
    for o in observations:
        if o.player_id not in known:
            result.unknown_players += 1
            continue
        if o.team:
            teams[o.player_id] = o.team
        if not (o.restates or should_record(latest.get(o.player_id, o.report.source), o.report)):
            continue
        if o.report.source == "nba_report" and latest.get(o.player_id, "nba_report") is None:
            named.add(o.player_id)
        latest.put(o.player_id, o.report)
        rows.append(_report_row(o, game_date, run_id))
    if rows:
        AvailabilityReport.insert_many(rows).execute()
    result.reports = len(rows)
    touched = {row["player"] for row in rows} | set(also)
    if touched:
        result.verdicts = _resolve_verdicts(game_date, touched, teams=teams, slate=slate, now=now, named=named)
    return result


def _known_players(player_ids: set[int]) -> set[int]:
    if not player_ids:
        return set()
    return {p.id for p in Player.select(Player.id).where(Player.id.in_(sorted(player_ids)))}


def _report_row(o: Observation, game_date: date, run_id) -> dict:
    r = o.report
    return {
        "player": o.player_id,
        "game_id": r.game_id,
        "game_date": game_date,
        "source": r.source,
        "status": r.status,
        "reason": r.reason,
        "detail": r.detail,
        "expected_return": r.expected_return,
        "source_time": r.source_time,
        "observed_at": r.observed_at,
        "confidence": r.confidence if r.confidence is not None else CONFIDENCE[r.source],
        "news_item": o.news_item_id,
        "pipeline_run_id": run_id,
    }


def _resolve_verdicts(
    game_date: date,
    player_ids: set[int],
    *,
    teams: Mapping[int, str],
    slate: Slate,
    now: datetime,
    named: Collection[int] = (),
) -> list[VerdictChange]:
    ids = sorted(player_ids)
    reports: dict[int, list[Report]] = {}
    for pid, report in map(_stored_report, db.execute_sql(REPORTS_FOR_SQL, (game_date, ids)).fetchall()):
        reports.setdefault(pid, []).append(report)
    stored: dict[int, PlayerAvailability] = {}
    current: dict[int, StoredVerdict] = {}
    stands_on: dict[int, Optional[str]] = {}     # the source each current row was decided by
    # Rows written before their date began (the NBA's report names tomorrow's game),
    # looked at now for the first time on the date itself: `next_row` reads each as
    # the date's first row, so what the report changed overnight is news once.
    ahead: set[int] = set()
    began = day_began(game_date)
    for row in PlayerAvailability.select(
        PlayerAvailability.player, PlayerAvailability.verdict, PlayerAvailability.previous_verdict,
        PlayerAvailability.changed_at, PlayerAvailability.updated_at, PlayerAvailability.decided_by,
        PlayerAvailability.expected_return, PlayerAvailability.moved_at, PlayerAvailability.news_at,
    ).where((PlayerAvailability.game_date == game_date) & PlayerAvailability.player.in_(ids)):
        stored[row.player_id] = row
        current[row.player_id] = StoredVerdict(row.verdict, row.previous_verdict, _aware(row.changed_at))
        stands_on[row.player_id] = row.decided_by
        if _aware(row.updated_at) < began <= now:
            ahead.add(row.player_id)
    previous = _previous_game_verdicts(
        game_date, [pid for pid in ids if pid not in current or pid in ahead], teams,
    )

    # What the source's flow finds the changes by (services/source_flow.py): the database's clock, read while
    # this transaction holds the write lock, so a later time is always a later commit.
    (written_at,), = db.execute_sql("SELECT clock_timestamp()").fetchall()
    todays = game_date == nba_date_et(now)

    rows: list[dict] = []
    out: list[VerdictChange] = []
    off = switched_off()
    for pid in ids:
        mine = reports.get(pid, [])
        if off:
            # Switched off: what the source already said stays in the log and out of the verdict.
            mine = [r for r in mine if r.source not in off]
        # The game a source named him for, where his team as we have it has none that date:
        # the box score's, else the report's (a player just traded is listed with his new team).
        named_game = next((r.game_id for r in mine if r.source == "nba_boxscore" and r.game_id), None) or next(
            (r.game_id for r in mine if r.source == "nba_report" and r.game_id), None)
        game = slate.context(teams.get(pid), game_id=named_game)
        verdict = resolve(mine, game)
        if verdict is None:
            if not ("news_claim" in off and stands_on.get(pid) == "news_claim"):
                continue
            # Only a claim spoke for him, and the claims are back in shadow: nothing says he
            # is anything but available, and no source decides it. (A row the report alone
            # decided is left as it is when the report is switched off: that stops the
            # reading of a feed, not the trust in what it said.)
            verdict = Verdict("available", decided_by=None, game_id=game.game_id if game.has_game else None)
        before, before_at = previous.get(pid, (None, None))
        row, changed = next_row(
            current.get(pid), verdict, now,
            verdict_at_previous_game=before, previous_game_changed_at=before_at,
            written_ahead=pid in ahead,
        )
        was = stored.get(pid)
        rows.append({
            "player": pid, "game_date": game_date, **row,
            "moved_at": written_at if _moved(was, row, pid in named) else was.moved_at if was else None,
            "news_at": written_at if changed and todays else was.news_at if was else None,
        })
        out.append(VerdictChange(pid, verdict.verdict, row["previous_verdict"], verdict.decided_by,
                                 verdict.game_id, changed, reason=row.get("reason"),
                                 changed_at=row.get("changed_at")))
    if rows:
        (PlayerAvailability.insert_many(rows)
         .on_conflict(
             conflict_target=[PlayerAvailability.player, PlayerAvailability.game_date],
             preserve=[getattr(PlayerAvailability, name) for name in _VERDICT_FIELDS],
         )
         .execute())
    return out


def _moved(was: Optional[PlayerAvailability], row: Mapping, named: bool) -> bool:
    """Whether what prices are read from a verdict has moved, as the projection reads the feed
    (services/live_projection_inputs.read_feed): each verdict for its own game.

    A date's first row is the first word on that game, so it moves them whatever his last game's said, but
    for an "available" that follows nothing else and ESPN fantasy's OUT after an "out", which is the last
    game's still standing. After it they move with the verdict, with when he is expected back, and with
    another source confirming ESPN fantasy's OUT. The NBA's report naming him for the first time (`named`)
    always moves them: his team has filed, and that is read of everyone on it."""
    if named:
        return True
    floor = row["verdict"] == "out" and row["decided_by"] == "espn_fantasy"
    if was is None:
        before = row["previous_verdict"] or "available"
        return before != "available" if row["verdict"] == "available" else not (floor and before == "out")
    stood = was.verdict == "out" and was.decided_by == "espn_fantasy"
    return (row["verdict"], row["expected_return"], floor) != (was.verdict, was.expected_return, stood)


# Each team's last game date before `day`, within the lookback.
PREVIOUS_GAME_DATES_SQL = """
    SELECT team, MAX(game_date) FROM (
        SELECT home_team_id AS team, game_date FROM nba.games
        WHERE game_date < %(day)s AND game_date >= %(since)s AND home_team_id = ANY(%(teams)s)
        UNION ALL
        SELECT away_team_id AS team, game_date FROM nba.games
        WHERE game_date < %(day)s AND game_date >= %(since)s AND away_team_id = ANY(%(teams)s)
    ) played
    GROUP BY team
"""
PREVIOUS_GAME_LOOKBACK = timedelta(days=365)
# Who was listed for his team's last game, as the prices read it (`read_feed`'s `was_out`)
LISTED_LAST_GAME_SQL = f"""
    SELECT a.player_id
    FROM ({PREVIOUS_GAME_DATES_SQL}) last (team, game_date)
    JOIN nba.player_profiles p ON p.team_id = last.team
    JOIN nba.player_availability a ON a.player_id = p.player_id AND a.game_date = last.game_date
    WHERE a.verdict = ANY(%(listed)s) AND a.reason IS DISTINCT FROM %(coach)s
"""


def listed_last_game(slate: Slate) -> set[int]:
    """The players on the date's teams who were listed out, doubtful or questionable for their
    team's last game before it. Blocking DB."""
    teams = sorted({team for g in slate.games for team in (g.home, g.away)})
    if not teams:
        return set()
    return {pid for (pid,) in db.execute_sql(LISTED_LAST_GAME_SQL, {
        "day": slate.game_date, "since": slate.game_date - LAST_GAME_WITHIN, "teams": teams,
        "listed": sorted(LISTED), "coach": COACH,
    }).fetchall()}


def _previous_game_verdicts(
    game_date: date, player_ids: Sequence[int], teams: Mapping[int, str],
) -> dict[int, tuple[str, Optional[datetime]]]:
    """Each player's verdict at his team's previous game and when it last moved;
    ("available", None) when he had no row there. Missing for a player whose team
    is unknown or played no game in the lookback."""
    wanted = {pid: teams[pid] for pid in player_ids if teams.get(pid)}
    if not wanted:
        return {}
    last = dict(db.execute_sql(PREVIOUS_GAME_DATES_SQL, {
        "day": game_date,
        "since": game_date - PREVIOUS_GAME_LOOKBACK,
        "teams": sorted(set(wanted.values())),
    }).fetchall())
    on = {pid: last[team] for pid, team in wanted.items() if team in last}
    if not on:
        return {}
    stored = {
        (row.player_id, row.game_date): (row.verdict, _aware(row.changed_at))
        for row in PlayerAvailability.select(
            PlayerAvailability.player, PlayerAvailability.game_date,
            PlayerAvailability.verdict, PlayerAvailability.changed_at,
        ).where(PlayerAvailability.player.in_(sorted(on)) & PlayerAvailability.game_date.in_(sorted(set(on.values()))))
    }
    return {pid: stored.get((pid, day), ("available", None)) for pid, day in on.items()}


def reaction_events(verdicts: Iterable[VerdictChange], slate: Slate, now: datetime) -> list[VerdictChange]:
    """The verdict changes the late-scratch reactor would hear about: out, doubtful
    or available, for a game that has not tipped (plan § 2, Events)."""
    return [
        v for v in verdicts
        if is_reaction_event(v.changed, v.verdict) and v.game_id and not slate.tipped(v.game_id, now)
    ]


REACTION_EVENT = "verdict.reaction"


def reaction_event(game_date: date, held: Sequence[VerdictChange]) -> dict:
    """The verdict.reaction event's keys: the changes the late-scratch swap and Dime answer, as the
    backend's event jobs read them (services/event_jobs.py), in the order they changed."""
    ordered = sorted(held, key=lambda v: (v.changed_at is None, v.changed_at.isoformat() if v.changed_at else ""))
    return {
        "players": sorted({v.player_id for v in held}),
        "dates": [game_date.isoformat()],
        "changes": [
            {
                "player_id": v.player_id,
                "game_date": game_date.isoformat(),
                "verdict": v.verdict,
                "previous_verdict": v.previous_verdict,
                "reason": v.reason,
                "source": v.decided_by,
                "changed_at": v.changed_at.isoformat() if v.changed_at else None,
            }
            for v in ordered
        ],
    }


def record_reactions(game_date: date, held: Sequence[VerdictChange]) -> Optional[int]:
    """Record this run's late scratches as one event (its id), or None when there are none.
    Call inside the `write_transaction()` that wrote their verdicts: the two are kept or
    lost together, so a failure here leaves the change for the next run to find again."""
    if not held:
        return None
    row = db.execute_sql(
        "SELECT ops.emit_event(%s, %s::jsonb)", (REACTION_EVENT, json.dumps(reaction_event(game_date, held))),
    ).fetchone()
    return row[0] if row else None


def record_boxscore(
    game_date: date,
    games: Sequence[tuple[str, Mapping, bool]],
    *,
    now: datetime,
    run_id,
) -> WriteResult:
    """The live-stats pipeline's hand-off: each (game_id, box score, tipped) it read
    this poll, as nba_boxscore reports. Blocking DB; a quiet poll is three reads."""
    slate = Slate.load(game_date)
    with write_transaction():
        latest = LatestReports.load(game_date, ("nba_boxscore",))
        box_latest = latest.of("nba_boxscore")
        observations: list[Observation] = []
        for game_id, game, tipped in games:
            observations += boxscore_observations(
                game_id, boxscore_players(game), tipped or boxscore_tipped(game), box_latest, now,
            )
        return write_observations(game_date, observations, latest=latest, slate=slate, now=now, run_id=run_id)


def record_claims(
    game_date: date,
    claims: Sequence[Observation],
    *,
    now: datetime,
    run_id,
) -> tuple[WriteResult, list[VerdictChange]]:
    """The news-claims pipeline's hand-off: what stored news items say about games on
    `game_date`, as news_claim reports, each with the team its player is on. Every
    one is written (a claim is one item's word, not a poll of a list), so hand over
    only items the log does not have.

    A note can reach us after the list it is about has changed (a feed that runs
    hours behind; the first run after the claims are switched on, which writes days
    of them). Where the log already has the report's answer to a claim, his team's
    list changed after the note without him on it, that answer is written with the
    claim (`answered_claims`), so no verdict stands on it until the next report.

    Returns the write and the late scratches among it: verdict changes for a game of
    the run's own date that has not tipped, recorded here with the write
    (`record_reactions`). When their event cannot be recorded this raises with
    nothing written, so the claims are still the log's to get and the next run hands
    them over again. A claim about a later date is written ahead, as the report's
    rows are, and is news to the first run of that date. Blocking DB."""
    slate = Slate.load(game_date)
    with write_transaction():
        latest = LatestReports.load(game_date, ("news_claim", "nba_report"))
        on_report = latest.of("nba_report")
        standing = StandingClaims.load(game_date, [(o.player_id, o.report) for o in claims])
        answers = answered_claims(
            standing, None, on_report,
            PlayerIndex(team_of={o.player_id: o.team for o in claims if o.team}), game_date, now,
            named={pid for pid, line in on_report.items() if line.status != "available"},
            carried=set(standing.lists_changed), changed=set(),
        )
        result = write_observations(
            game_date, [*(replace(o, restates=True) for o in claims), *answers],
            latest=latest, slate=slate, now=now, run_id=run_id,
        )
        held = reaction_events(result.verdicts, slate, now) if game_date == nba_date_et(now) else []
        record_reactions(game_date, held)
    return result, held


# ---- nba.player_injuries ---------------------------------------------------------------

# The backend reads a player's latest record from the last 7 days; an older one
# is not his status anyway.
INJURY_LOOKBACK = timedelta(days=8)
HURT_ON_RECORD_SQL = """
    SELECT DISTINCT ON (player_id) player_id, status
    FROM nba.player_injuries
    WHERE report_date <= %s AND report_date > %s
    ORDER BY player_id, report_date DESC
"""
SOURCES_REPORTED_SQL = "SELECT DISTINCT source FROM nba.availability_reports WHERE game_date = %s"


def write_injuries_compat(game_date: date, run_id) -> int:
    """Today's verdicts as nba.player_injuries rows (report_date = the NBA date),
    for that table's readers. Writes only rows that differ; returns how many.

    Hurt players get their verdict. A player whose latest record says hurt is
    cleared with `Available` once today says he is healthy: an `available`
    verdict, or no verdict at all after both ESPN feeds have reported today (so
    one feed failing never clears a player the other has out).
    """
    verdicts = {
        row.player_id: row
        for row in PlayerAvailability.select().where(PlayerAvailability.game_date == game_date)
    }
    wanted: dict[int, tuple] = {}
    for pid, v in verdicts.items():
        label = INJURY_LABELS.get(v.verdict)
        if label is None or label == "Available":
            continue
        box = v.decided_by == "nba_boxscore"  # its reason is a code (INACTIVE_INJURY), not an injury
        wanted[pid] = (label, None if box else v.reason, v.detail, v.expected_return)

    on_record = dict(db.execute_sql(HURT_ON_RECORD_SQL, (game_date, game_date - INJURY_LOOKBACK)).fetchall())
    hurt_on_record = {pid for pid, status in on_record.items() if status != "Available"}
    both_feeds = {"espn_injuries", "espn_fantasy"} <= {
        row[0] for row in db.execute_sql(SOURCES_REPORTED_SQL, (game_date,)).fetchall()
    }
    for pid in hurt_on_record - set(wanted):
        verdict = verdicts.get(pid)
        if (verdict is not None and verdict.verdict == "available") or (verdict is None and both_feeds):
            wanted[pid] = ("Available", None, None, None)

    today = {
        row.player_id: (row.status, row.injury_type, row.injury_detail, row.expected_return)
        for row in PlayerInjury.select().where(PlayerInjury.report_date == game_date)
    }
    written = 0
    for pid, values in sorted(wanted.items()):
        if today.get(pid) == values:
            continue
        status, injury_type, injury_detail, expected_return = values
        PlayerInjury.upsert_injury(
            player_id=pid, report_date=game_date, status=status, injury_type=injury_type,
            injury_detail=injury_detail, expected_return=expected_return, pipeline_run_id=run_id,
        )
        written += 1
    return written


# ---- the pipeline ----------------------------------------------------------------------


class AvailabilityPipeline(BasePipeline):
    """
    One availability tick: read the due sources, log what changed, re-resolve
    the verdicts it touched, record the late scratches as an event, refresh
    player_injuries.
    """

    config = PipelineConfig(
        name="availability",
        display_name="Player Availability",
        description="Who is out, doubtful or available for each game, from the NBA's injury report, "
                    "ESPN's injury list, ESPN fantasy and the NBA box score",
        target_table="nba.player_availability",
        category=PipelineCategory.SCHEDULED,
        trigger_slug="availability",
        cron_job="availability",
        # The route skips a tick with no source due; the dashboard's Run polls them all.
        force_on_run=True,
        timeout_seconds=120,
    )

    def __init__(self):
        super().__init__()
        self.injuries_extractor = ESPNInjuriesExtractor()
        self.report_extractor = NbaInjuryReportExtractor()
        self.espn_extractor = ESPNExtractor()
        self.nba_extractor = NBAApiExtractor()

    def execute(self, ctx: PipelineContext) -> None:
        now = datetime.now(timezone.utc)
        game_date = ctx.game_date()
        slate = Slate.load(game_date)
        due = Due.from_options(ctx.options) or poll_everything(now, slate)
        ctx.log.info(
            "availability_due",
            game_date=str(game_date),
            espn_injuries=due.espn_injuries,
            espn_fantasy=due.espn_fantasy,
            nba_report=due.nba_report,
            boxscore_games=list(due.boxscore_games),
        )

        # Network first, outside the write transaction.
        injuries = self._read(ctx, "espn_injuries", self.injuries_extractor.extract) if due.espn_injuries else None
        fantasy = self._read(ctx, "espn_fantasy", self.espn_extractor.get_player_data) if due.espn_fantasy else None
        boxes: list[tuple[str, dict]] = []
        for game_id in due.boxscore_games:
            game = self._read(ctx, "nba_boxscore", self.nba_extractor.get_live_box_score, game_id)
            if game is None:
                continue
            if not game:
                ctx.increment_skipped(1, "boxscore_not_up")
                continue
            boxes.append((game_id, game))
        reads_report = due.nba_report and settings.availability_reads_nba_report
        stamp, report = self._read_report(ctx, now) if reads_report else (None, None)
        # Verdicts the report wrote for today before today began: this run looks at them.
        unseen = written_ahead(game_date) | decided_by(game_date, switched_off())
        # A new process has read no report yet: its first read resolves every player the
        # report names, not only the lines that changed, so a restart (a deploy, the switch
        # turned back on) leaves no verdict resolved under the rules of the process before.
        first_read = report_read() is None
        index = (
            PlayerIndex.load() if injuries is not None or fantasy is not None or report is not None or unseen
            else PlayerIndex()
        )

        skips: Counter = Counter()
        with write_transaction():
            latest = LatestReports.load(game_date)
            observations: list[Observation] = []
            if injuries is not None:
                entries, unparsed = injuries
                skips["espn_injuries_unparsed"] += unparsed
                observations += espn_injury_observations(entries, latest.of("espn_injuries"), index, now, skips)
            if fantasy is not None:
                observations += fantasy_observations(fantasy, latest.of("espn_fantasy"), index, now, skips)
            if report is not None:
                skips["nba_report_unparsed"] += report.unparsed
                from_report = report_observations(
                    report.on(game_date), report.issued_at, latest.of("nba_report"), index, slate, now, skips,
                    claims=standing_claims(game_date), last_game=listed_last_game(slate),
                )
                observations += from_report
                if first_read:
                    unseen |= {o.player_id for o in from_report}
            box_latest = latest.of("nba_boxscore")
            for game_id, game in boxes:
                # Last, so the box score's team wins for the players it lists.
                observations += boxscore_observations(
                    game_id, boxscore_players(game), boxscore_tipped(game), box_latest, now,
                )
            result = write_observations(
                game_date, observations, latest=latest, slate=slate, now=now,
                run_id=ctx.run_id, team_of=index.team_of, also=unseen,
            )
            # With the verdicts, or not at all: a late scratch whose event is lost is never
            # news again, so a run that cannot record it keeps nothing and the next one
            # finds the same change.
            held = reaction_events(result.verdicts, slate, now)
            event_id = record_reactions(game_date, held)

        ahead: list[WriteResult] = []
        if report is not None:
            try:
                ahead = self._write_report_ahead(ctx, report, game_date, index, now, skips, everyone=first_read)
            except Exception as exc:
                # Today's rows are committed and their changes are posted below. The stamp
                # stays unread, so the next tick reads this report again: today's part
                # writes nothing twice, and the games ahead are written then.
                ctx.increment_failed(1, "nba_report_ahead_failed")
                ctx.log.warning("availability_report_ahead_failed", stamp=report.issued_at.isoformat(),
                                error=f"{type(exc).__name__}: {exc}")
            else:
                # Read and written: this stamp is done. A run that fails before here reads it again.
                mark_report_read(stamp)
            missing = unmatched_names(report, index)
            if missing:
                ctx.log.warning("nba_report_unmatched_players", stamp=report.issued_at.isoformat(),
                                count=len(missing), names=missing[:40])

        ctx.increment_records(result.reports + sum(r.reports for r in ahead))
        skips["unknown_player"] += result.unknown_players + sum(r.unknown_players for r in ahead)
        for reason, count in sorted(skips.items()):
            if count:
                ctx.increment_skipped(count, reason)

        for event in held:
            ctx.log.info(
                "availability_reaction",
                player_id=event.player_id,
                verdict=event.verdict,
                previous_verdict=event.previous_verdict,
                decided_by=event.decided_by,
                game_id=event.game_id,
            )
        injuries_written = self._write_injuries(ctx, game_date)
        if not settings.news_claims_live:
            self._withdraw_claims_ahead(ctx, game_date, index, now)
        ctx.log.info(
            "availability_complete",
            game_date=str(game_date),
            observations=len(observations),
            reports_written=result.reports,
            verdicts_written=len(result.verdicts),
            verdicts_changed=len(result.changes),
            report_stamp=report.issued_at.isoformat() if report is not None else None,
            reports_written_ahead=sum(r.reports for r in ahead),
            verdicts_changed_ahead=sum(len(r.changes) for r in ahead),
            reactions=len(held),
            reaction_event=event_id,
            injuries_written=injuries_written,
        )

    def _read_report(self, ctx: PipelineContext, now: datetime) -> tuple[Optional[datetime], Optional[InjuryReport]]:
        """The newest report not read yet and its stamp, or (None, None): none newer than the
        last one read is up (counted skipped), or it is not readable (counted failed, and the
        run goes on without it).

        A file the parser does not know will not read better two minutes later, so its
        stamp is marked read: one failure a report, not one a tick."""
        try:
            found = newest_report(self.report_extractor, now, report_read())
        except Exception as exc:
            ctx.increment_failed(1, "nba_report_unavailable")
            ctx.log.warning("availability_source_failed", source="nba_report", args=[],
                            error=f"{type(exc).__name__}: {exc}")
            return None, None
        if found is None:
            ctx.increment_skipped(1, "nba_report_nothing_new")
            return None, None
        stamp, pdf = found
        try:
            report = parse_injury_report(pdf)
        except ReportLayoutError as exc:
            mark_report_read(stamp)
            ctx.increment_failed(1, "nba_report_unreadable")
            ctx.log.error("availability_report_unreadable", stamp=stamp.isoformat(), error=str(exc))
            return None, None
        if report.issued_at != stamp:
            ctx.log.warning("nba_report_stamp_mismatch", asked=stamp.isoformat(), titled=report.issued_at.isoformat())
        return stamp, report

    @staticmethod
    def _write_report_ahead(
        ctx: PipelineContext, report: InjuryReport, game_date: date, index: PlayerIndex, now: datetime,
        skips: Counter, *, everyone: bool = False,
    ) -> list[WriteResult]:
        """The report's games after the run's own date (tomorrow's, as a rule), each under its
        own date: its rows, and the verdicts they resolve to, so a game has a verdict the
        evening before. Nothing here is posted as a late scratch: the first run of the game's
        own date looks at these rows (`written_ahead`) and posts what changed since his last game.
        `everyone`: resolve every player the report names, not only the lines that changed."""
        results: list[WriteResult] = []
        for day in report.game_dates:
            if day <= game_date:
                continue
            slate = Slate.load(day)
            with write_transaction():
                latest = LatestReports.load(day, ("nba_report",))
                observations = report_observations(
                    report.on(day), report.issued_at, latest.of("nba_report"), index, slate, now, skips,
                    claims=standing_claims(day), last_game=listed_last_game(slate),
                )
                results.append(write_observations(
                    day, observations, latest=latest, slate=slate, now=now,
                    run_id=ctx.run_id, team_of=index.team_of,
                    also={o.player_id for o in observations} if everyone else (),
                ))
        return results

    @staticmethod
    def _withdraw_claims_ahead(ctx: PipelineContext, game_date: date, index: PlayerIndex, now: datetime) -> None:
        """With the news claims back in shadow: the verdicts a claim decided for games after the
        run's own date, resolved again without it (today's are, among the run's own). Nothing to
        do once that is done. Never raises: today's verdicts are committed and posted."""
        try:
            ahead = claimed_ahead(game_date)
            if not ahead:
                return
            team_of = index.team_of or PlayerIndex.load().team_of
            for day, players in sorted(ahead.items()):
                slate = Slate.load(day)
                with write_transaction():
                    write_observations(day, [], latest=LatestReports(), slate=slate, now=now,
                                       run_id=ctx.run_id, team_of=team_of, also=players)
            ctx.log.info("availability_claims_withdrawn", dates=[day.isoformat() for day in sorted(ahead)],
                         verdicts=sum(len(players) for players in ahead.values()))
        except Exception as exc:
            ctx.increment_failed(1, "claims_not_withdrawn")
            ctx.log.error("availability_claims_not_withdrawn", error=f"{type(exc).__name__}: {exc}")

    @staticmethod
    def _write_injuries(ctx: PipelineContext, game_date: date) -> int:
        """The nba.player_injuries copy of today's verdicts. A failure is counted and the run goes
        on: the verdicts are committed, so the swaps they call for must still be posted."""
        if not settings.availability_writes_injuries:
            return 0
        try:
            return write_injuries_compat(game_date, ctx.run_id)
        except Exception as exc:
            ctx.increment_failed(1, "injuries_write_failed")
            ctx.log.error("availability_injuries_write_failed", game_date=str(game_date),
                          error=f"{type(exc).__name__}: {exc}")
            return 0

    @staticmethod
    def _read(ctx: PipelineContext, source: str, fetch, *args):
        """One source's fetch; a failure is counted and the run goes on without it."""
        try:
            data = fetch(*args)
        except Exception as exc:
            ctx.increment_failed(1, f"{source}_unavailable")
            ctx.log.warning(
                "availability_source_failed", source=source, args=[str(a) for a in args],
                error=f"{type(exc).__name__}: {exc}",
            )
            return None
        if data is None and source == "nba_boxscore":
            return {}  # not up yet: not a failure
        return data
