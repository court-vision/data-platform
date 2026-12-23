"""
Injury Report History Pipeline

The NBA's official injury report as it stood at 5:30 PM ET, one a day, into
nba.injury_reports and nba.injury_report_lines, back to October 2019. It is
what a replay of the pricing model reads to know who was listed as what
(features `engine/src/replay/`): nothing stored it before November 2026.

A report lists that night's games and the next day's, so a season needs the one
of every day its teams played and of the day before. The line on the day itself
is what was known at lineup time; the one a day earlier is what a morning knew.

Manual trigger, two uses:
- the history load: `options.seasons`, or none for every season from
  `FIRST_SEASON` to this one;
- the yearly append, once a season is over: the same call.

A day is stored whole in one transaction, and a day that is stored is not asked
for again (`options.force` reads the seasons named again). So a run that stopped
is finished by the next, and one with nothing left to read reads nothing. A day
with no report (the All-Star break's) is stored as `missing`; one the reader
could not read as `unread`, and the next run tries it again. A report that was
read once stays when a later read of its day comes back with nothing.

The files are the league's own archive, read with the reader the availability
pipeline uses. It is a quarter of a second of work a report and a season has
170, so the whole history takes about ten minutes.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Iterable, Mapping, Optional

from core.settings import settings
from db.base import db
from cv_core.db.models.nba import Game, Player, PlayerGameStats
from db.models.nba import InjuryReport, InjuryReportLine
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.daily_rankings import today_et
from pipelines.extractors.nba_injury_report import InjuryReport as Report
from pipelines.extractors.nba_injury_report import NbaInjuryReportExtractor, ReportEntry, ReportLayoutError
from pipelines.readiness import REGULAR_SEASON_PREFIX
from pipelines.transformers import normalize_name
from services.projection_shapes import season_label, season_start

FIRST_SEASON = 2019             # the league's archive starts with 2018-19, whose layout says too little
BATCH_SIZE = 500
SUFFIXES = frozenset(("jr", "sr", "ii", "iii", "iv", "v"))


def bare(name: str) -> str:
    """A name folded, less the suffix some write and others don't: "Jimmy Butler III" -> "jimmy butler"."""
    words = normalize_name(name).replace(".", "").split()
    while len(words) > 2 and words[-1] in SUFFIXES:
        words.pop()
    return " ".join(words)


@dataclass
class Names:
    """Who a name on a season's reports is: every player we know, and who played for whom that season."""

    players: Mapping[int, str]                                       # his name as nba.players has it
    teams: Mapping[int, set[str]] = field(default_factory=dict)      # the teams he played for that season
    by_name: dict[str, list[int]] = field(init=False)
    by_bare_name: dict[str, list[int]] = field(init=False)

    def __post_init__(self) -> None:
        self.by_name, self.by_bare_name = defaultdict(list), defaultdict(list)
        for pid, name in self.players.items():
            self.by_name[normalize_name(name)].append(pid)
            self.by_bare_name[bare(name)].append(pid)

    @classmethod
    def load(cls, season: str) -> "Names":
        """Blocking DB."""
        teams: dict[int, set[str]] = defaultdict(set)
        for pid, team in (
            PlayerGameStats.select(PlayerGameStats.player, PlayerGameStats.team).distinct()
            .where((PlayerGameStats.season == season) & PlayerGameStats.team.is_null(False)).tuples()
        ):
            teams[pid].add(team)
        return cls({pid: name for pid, name in Player.select(Player.id, Player.name_normalized).tuples() if name}, teams)

    def match(self, entry: ReportEntry, team: str) -> Optional[int]:
        """His NBA id, or None when nobody has the name, or two do and neither played for `team`.

        The name as nba.players writes it; the listed order (a family name first: the report's
        "Yang, Hansen" is "Yang Hansen" there); without the suffix; and last a teammate of the same
        family name whose first name starts alike ("Sarr, Alexandre" is "Alex Sarr" there)."""
        listed = " ".join(entry.listed_as.replace(",", " ").split())
        for known in (self.by_name.get(normalize_name(entry.name)), self.by_name.get(normalize_name(listed)),
                      self.by_bare_name.get(bare(entry.name))):
            found = self._one_of(known or [], team)
            if found is not None:
                return found
        first, *_, family = bare(entry.name).split() if " " in bare(entry.name) else ("", "")
        alike = [
            pid for pid, teams in self.teams.items()
            if team in teams and (words := bare(self.players.get(pid, "")).split())
            and words[-1] == family and words[0][:3] == first[:3]
        ]
        return alike[0] if len(alike) == 1 else None

    def _one_of(self, known: list[int], team: str) -> Optional[int]:
        """The one of these, else the one who played for `team`, else the one who played that season."""
        for candidates in (known, [p for p in known if team in self.teams.get(p, ())],
                           [p for p in known if p in self.teams]):
            if len(candidates) == 1:
                return candidates[0]
        return None


def report_days(game_days: Iterable[date], before: date) -> list[date]:
    """The days whose reports a season needs, in order: each game day and the one before it."""
    days = {day - timedelta(days=back) for day in game_days for back in (0, 1)}
    return sorted(day for day in days if day < before)


def lines_of(day: date, report: Report, names: Names) -> list[dict]:
    """A report's player lines as rows. Left out: a status the reader has no word for, and a team
    that is not one of the matchup's (the All-Star game's)."""
    rows: dict[tuple, dict] = {}
    for team in report.teams:
        if team.team is None:
            continue
        for entry in team.entries:
            if entry.status is None:
                continue
            row = {
                "report": day, "game_date": team.game_date, "team": team.team, "listed_as": entry.listed_as[:100],
                "player_id": names.match(entry, team.team), "status": entry.status, "reason": entry.detail,
            }
            rows[(row["game_date"], row["team"], row["listed_as"])] = row
    return list(rows.values())


class InjuryReportHistoryPipeline(BasePipeline):
    """Load the 5:30 PM ET injury report of every day of the seasons asked for."""

    config = PipelineConfig(
        name="injury_report_history",
        display_name="Injury Report History",
        description="The NBA's 5:30 PM ET injury report, one a day back to October 2019, for replaying past seasons",
        target_table="nba.injury_reports",
        category=PipelineCategory.SCHEDULED,
        trigger_slug="injury-report-history",
        timeout_seconds=1800,
    )

    def __init__(self):
        super().__init__()
        self.extractor = NbaInjuryReportExtractor()

    def execute(self, ctx: PipelineContext) -> None:
        options = ctx.options or {}
        last = season_start(settings.nba_season)
        seasons = list(options.get("seasons") or [season_label(y) for y in range(FIRST_SEASON, last + 1)])
        for season in seasons:
            self._season(ctx, season, force=bool(options.get("force")))

    def _season(self, ctx: PipelineContext, season: str, *, force: bool) -> None:
        games = (
            Game.select(Game.game_date).distinct()
            .where((Game.season == season) & Game.game_id.startswith(REGULAR_SEASON_PREFIX)).tuples()
        )
        days = report_days((day for (day,) in games), today_et())
        if not days:
            ctx.log.warning("injury_report_history_no_games", season=season)
            return
        if not force:
            stored = {day for (day,) in InjuryReport.select(InjuryReport.report_day)
                      .where(InjuryReport.report_day.in_(days) & (InjuryReport.state != "unread")).tuples()}
            days = [day for day in days if day not in stored]
        if not days:
            ctx.log.info("injury_report_history_whole", season=season)
            return
        names = Names.load(season)
        states: Counter = Counter()
        unknown: Counter = Counter()
        for day in days:
            state, rows = self._day(ctx, day, names)
            states[state] += 1
            unknown.update(row["listed_as"] for row in rows if row["player_id"] is None)
            ctx.increment_records(len(rows))
        ctx.log.info("injury_report_history_season", season=season, days=len(days), **states,
                     unknown_names=len(unknown), most_unknown=[name for name, _ in unknown.most_common(5)])

    def _day(self, ctx: PipelineContext, day: date, names: Names) -> tuple[str, list[dict]]:
        """Read and store one day's report: how that went, and the lines stored."""
        header: dict = {"report_day": day, "state": "missing"}
        rows: list[dict] = []
        pdf = self.extractor.fetch_evening(day)
        if pdf is not None:
            try:
                report = self.extractor.read(pdf)
            except ReportLayoutError as exc:
                ctx.log.warning("injury_report_unread", day=str(day), error=str(exc))
                header["state"] = "unread"
            else:
                rows = lines_of(day, report, names)
                header |= {
                    "state": "read", "issued_at": report.issued_at, "unread_rows": report.unparsed,
                    "not_filed": [[str(t.game_date), t.team] for t in report.teams if not t.submitted],
                }
        if header["state"] != "read" and InjuryReport.get_or_none(report_day=day, state="read"):
            ctx.log.warning("injury_report_kept", day=str(day), now=header["state"])
            return "kept", []
        with db.atomic():
            InjuryReport.delete().where(InjuryReport.report_day == day).execute()    # its lines go with it
            InjuryReport.create(**header)
            for i in range(0, len(rows), BATCH_SIZE):
                InjuryReportLine.insert_many(rows[i : i + BATCH_SIZE]).execute()
        return header["state"], rows
