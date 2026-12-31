"""
Model Score Pipeline: how the pricing model's lines did, scored each morning.

Every morning of the season `live_projection` stores each player's line and
the chance he plays, for every game his team has left. This scores those rows
against the box scores of the nights since, and stores the sums in
nba.model_scores. The dashboard's Model page reads them, and so does the alert
this sends when the model starts to miss in a way that lasts
(services/facts/model_scores.py says what counts as one).

One night is judged on up to three mornings' rows (`DAYS_AHEAD`): its own,
the week before's and the one four weeks before. The first is what tonight's
prices were; the others, how the same row did a week and a month out.

Facts here, arithmetic in the engine: this decides which nights are over, and
reads the stored rows, the box scores, each player's age and his average so
far; the features service prices the rows for the night and scores them
(`EngineClient.scored`), as it does for every reader of them. What a stat is
worth in points is sent too: Court Vision's standard scoring, from cv-core.

It runs as the last link of the daily-rankings trigger, in the background once
the day's boards are stored, so nothing a user reads waits for it or fails
with it. Each run scores every night that has stored rows and no score yet, so
the first one catches up on the whole season and one after a morning that
failed makes up for it. It also scores the last `RESCORE_DAYS` days again: the
NBA corrects its box scores for a few days. A forced run (`?force=true`)
scores the season again, for a change to the scoring itself.

A night's own morning is asked for more: the steps each line was built in (his
usual line, his last few games, teammates out, the opponent, and so on). Every
player's projected line, what he did and those steps are kept whole in
nba.night_lines, and the steps summed beside the score, for the page's view of
projected against actual. A night scored without its steps (before there were
any, or the engine could not say) is scored again once the new ones are done.

A night counts once the box-score batch has written every game of it. One
still short after `LATE_DAYS` days is scored on the games it has. A player
counts when the team his row names played that night, whether or not he did:
that he sat is what his chance to play is judged on. On rows a week or more
old, one who has changed teams since is left out (his row priced other games).
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Iterable, Iterator, Literal, Mapping, Optional, cast

from cv_core.scoring_vocab import DEFAULT_POINT_WEIGHTS
from typestry import features

from cv_core.logging import get_correlation_id
from core.settings import settings
from db.base import db
from cv_core.db.models.nba import Game, PlayerGameStats, PlayerHistory, PlayerProfile
from db.models.nba import ModelScore, NightLine
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.daily_rankings import today_et
from pipelines.live_projection import LIVE_STATS_PIPELINE, SOURCE
from services.facts.readiness import REGULAR_SEASON_PREFIX
from services.checks import ops_checks
from services.clients.engine_client import ScoredNight, engine_client_from_settings
from services.facts.model_scores import DAYS_AHEAD, findings, lately_found, stored_nights
from services.facts.projection_shapes import LINE_KEYS, season_label, season_start

# The NBA corrects its box scores for a few days
RESCORE_DAYS = 3
# A night still short of a game's box score after this many days is scored without it
LATE_DAYS = 3

MORNINGS_SQL = """
    SELECT DISTINCT as_of_date FROM nba.player_projections WHERE season = %s AND source = %s
"""
# Of `raw`, what prices a day and how he stood that morning: the rest is several times the size
ROWS_SQL = f"""
    SELECT player_id, raw->>'team', min, {", ".join(LINE_KEYS)},
           jsonb_build_object(
               'version', raw->'version', 'rates', raw->'rates', 'near', raw->'near', 'timeline', raw->'timeline',
               'parts', jsonb_build_object('games_played', raw->'parts'->'games_played',
                                           'streak', raw->'parts'->'streak'))
    FROM nba.player_projections
    WHERE season = %s AND source = %s AND as_of_date = %s
    ORDER BY player_id
"""
TEAMS_SQL = """
    SELECT as_of_date, player_id, raw->>'team' FROM nba.player_projections
    WHERE season = %s AND source = %s AND as_of_date = ANY(%s)
"""

# What `ModelScore.nights` holds of a player: his whole lines are in nba.night_lines
_SUMMARY: tuple[Literal["player_id", "chance", "minutes", "points", "had_minutes", "had_points"], ...] = (
    "player_id", "chance", "minutes", "points", "had_minutes", "had_points")


class ModelScoreFailed(RuntimeError):
    """The engine could not score a night. What was scored before it is stored, and the next run
    takes up the rest."""


@dataclass(frozen=True)
class BoxLine:
    """One player's regular-season game (nba.player_game_stats)."""

    player_id: int
    team: str
    game_id: str
    game_date: date
    minutes: float
    stats: Mapping[str, float]                  # LINE_KEYS


def box_lines(season: str, before: date) -> list[BoxLine]:
    G = PlayerGameStats
    columns = [getattr(G, k) for k in LINE_KEYS]
    query = (
        G.select(G.player, G.team, G.game, G.game_date, G.min, *columns)
        .where((G.season == season) & (G.season_type == "regular") & (G.game_date < before)
               & G.game.is_null(False) & G.team.is_null(False))
        .tuples()
    )
    return [
        BoxLine(player_id=pid, team=team, game_id=game_id, game_date=day, minutes=float(minutes or 0),
                stats={k: float(v or 0) for k, v in zip(LINE_KEYS, stats)})
        for pid, team, game_id, day, minutes, *stats in query
    ]


def live_written_games(season: str, since: date) -> frozenset[str]:
    """The games from `since` on whose every line the live-stats run wrote: over, but not yet in
    the NBA's game log as the night's box-score batch stores it."""
    rows = db.execute_sql(
        "SELECT s.game_id FROM nba.player_game_stats s "
        "LEFT JOIN nba.pipeline_runs r ON r.id = s.pipeline_run_id "
        "WHERE s.season = %s AND s.game_date >= %s AND s.game_id IS NOT NULL "
        "GROUP BY s.game_id HAVING bool_and(r.pipeline_name IS NOT DISTINCT FROM %s)",
        (season, since, LIVE_STATS_PIPELINE),
    ).fetchall()
    return frozenset(game_id for (game_id,) in rows)


def player_ages(season: str, as_of: date) -> dict[int, float]:
    last = season_label(season_start(season) - 1)
    ages = {
        pid: float(age) + 1.0
        for pid, age in PlayerHistory.select(PlayerHistory.player_id, PlayerHistory.age)
        .where((PlayerHistory.season == last) & PlayerHistory.age.is_null(False)).tuples()
    }
    opening = date(season_start(season), 10, 20)        # an age is "as of the season", as nba.player_history counts it
    for pid, born in (PlayerProfile.select(PlayerProfile.player, PlayerProfile.birthdate)
                      .where(PlayerProfile.birthdate.is_null(False)).tuples()):
        if pid not in ages:
            ages[pid] = (opening - born).days / 365.25
    return ages


@dataclass
class Night:
    """A night that is over: who played in it."""

    had: dict[int, features.StoredLine] = field(default_factory=dict)
    teams: set[str] = field(default_factory=set)


def line_of(minutes: float, stats: Mapping[str, float]) -> features.StoredLine:
    """A line as the engine is sent it: `LINE_KEYS` and the minutes are its stats, by name."""
    return cast(features.StoredLine, {"min": minutes, **{key: stats[key] for key in LINE_KEYS}})


def nights_over(
    lines: Iterable[BoxLine], scheduled: Mapping[date, set[str]], early: frozenset[str], today: date,
) -> tuple[dict[date, Night], dict[date, int]]:
    """(the regular-season nights before `today` that can be scored, the recent ones that can't yet
    with how many games each is short of). A game whose lines only the live-stats run has written
    (`early`) is one still to come."""
    nights: dict[date, Night] = defaultdict(Night)
    landed: dict[date, set[str]] = defaultdict(set)
    for line in lines:
        if (line.game_date < today and line.game_id.startswith(REGULAR_SEASON_PREFIX)
                and line.game_id not in early):
            night = nights[line.game_date]
            night.had[line.player_id] = line_of(line.minutes, line.stats)
            night.teams.add(line.team)
            landed[line.game_date].add(line.game_id)
    short = {}
    for day, games in scheduled.items():
        missing = len(games - landed[day])
        if missing and today - timedelta(days=LATE_DAYS) <= day < today:
            short[day] = missing
            nights.pop(day, None)
    return dict(nights), short


class Averages:
    """Each player's average over his games before a morning, for mornings asked in order."""

    def __init__(self, lines: Iterable[BoxLine]):
        self._lines = sorted(lines, key=lambda line: line.game_date)
        self._at = 0
        self._games: dict[int, int] = defaultdict(int)
        self._sums: dict[int, dict[str, float]] = {}

    def before(self, morning: date) -> dict[int, features.SeasonAverage]:
        while self._at < len(self._lines) and self._lines[self._at].game_date < morning:
            line = self._lines[self._at]
            sums = self._sums.setdefault(line.player_id, dict.fromkeys(("min", *LINE_KEYS), 0.0))
            sums["min"] += line.minutes
            for key in LINE_KEYS:
                sums[key] += line.stats[key]
            self._games[line.player_id] += 1
            self._at += 1
        return {
            pid: {"games": self._games[pid],
                  "line": line_of(sums["min"] / self._games[pid],
                                  {key: value / self._games[pid] for key, value in sums.items()})}
            for pid, sums in self._sums.items()
        }


def mornings_to_score(
    mornings: Iterable[date], nights: Iterable[date], scored: set[tuple[date, int]], today: date, force: bool,
) -> dict[date, list[int]]:
    """Which stored mornings to score, in order, and how many days ahead of each: the nights with no
    score yet, and the last `RESCORE_DAYS` days' again."""
    over, again = set(nights), today - timedelta(days=RESCORE_DAYS)
    out = {}
    for morning in sorted(mornings):
        ahead = []
        for days in DAYS_AHEAD:
            night = morning + timedelta(days=days)
            if night in over and (force or (night, days) not in scored or night >= again):
                ahead.append(days)
        if ahead:
            out[morning] = ahead
    return out


class ModelScorePipeline(BasePipeline):
    """Score the pricing model's stored lines against the nights since."""

    config = PipelineConfig(
        name="model_score",
        display_name="Model Score",
        description="How far off the pricing model's lines and chances to play were, night by night",
        target_table="nba.model_scores",
        category=PipelineCategory.SCHEDULED,
        plan="morning",
        depends_on=("daily_rankings",),     # it reads neither: the day's boards go first
        tries=3,
        trigger_slug="model-score",
        cron_job="daily-rankings",      # the last link of the chain, in the background after the day's boards
        timeout_seconds=300,
    )

    def __init__(self):
        super().__init__()
        self.engine = engine_client_from_settings()

    def execute(self, ctx: PipelineContext) -> None:
        force = bool((ctx.options or {}).get("force"))
        season, today = settings.nba_season, today_et()
        if not ModelScore.table_exists():
            # the backend's migration 0078 has not been applied yet
            ctx.increment_skipped(1, "no_table")
            ctx.log.warning("model_score_no_table")
            return

        lines = box_lines(season, today)
        early = live_written_games(season, today - timedelta(days=LATE_DAYS))
        nights, short = nights_over(lines, self._scheduled(season, today), early, today)
        if short:
            ctx.log.info("model_score_nights_short", nights={str(day): games for day, games in sorted(short.items())})
        mornings = [day for (day,) in db.execute_sql(MORNINGS_SQL, (season, SOURCE)).fetchall()]
        stored = list(ModelScore.select(ModelScore.game_date, ModelScore.days_ahead, ModelScore.steps.is_null())
                      .where(ModelScore.season == season).tuples())
        scored = {(night, ahead) for night, ahead, _none in stored}
        plan = mornings_to_score(mornings, nights, scored, today, force)
        # those of before there were any, or that the engine could not say
        no_steps = {night: [0] for night, ahead, none in sorted(stored)
                    if none and not ahead and night in nights and 0 not in plan.get(night, ())}
        if not plan and not no_steps:
            ctx.log.info("model_score_nothing_to_score", nights=len(nights), mornings=len(mornings))
            return

        first_time = set()
        for night, ahead, _steps in self._score(ctx, season, plan, nights, lines):
            if ahead == 0 and (night, 0) not in scored:
                first_time.add(night)
        ctx.log.info("model_scored", mornings=len(plan), nights=len(nights), new_nights=len(first_time))
        if any(ahead == 0 for _night, ahead in scored):     # the season's first run catches up, and sends nothing
            self._tell(ctx, season, first_time)

        filled = 0
        for _night, _ahead, steps in self._score(ctx, season, no_steps, nights, lines):
            filled += steps     # one the engine still can't tell holds up none of the others
        if no_steps:
            ctx.log.info("model_steps_filled", nights=filled, left=len(no_steps) - filled)

    @staticmethod
    def _scheduled(season: str, before: date) -> dict[date, set[str]]:
        games: dict[date, set[str]] = defaultdict(set)
        for day, game_id in (
            Game.select(Game.game_date, Game.game_id)
            .where((Game.season == season) & (Game.game_date < before)
                   & Game.game_id.startswith(REGULAR_SEASON_PREFIX)).tuples()
        ):
            games[day].add(game_id)
        return games

    def _score(
        self, ctx: PipelineContext, season: str, plan: Mapping[date, list[int]], nights: Mapping[date, Night],
        lines: list[BoxLine],
    ) -> Iterator[tuple[date, int, bool]]:
        """Score and store each morning of the plan; each (night, days ahead, whether its lines have
        their steps) as it is stored."""
        if not plan:
            return
        ages = player_ages(season, max(plan))
        averages = Averages(lines)
        later = sorted({morning + timedelta(days=days) for morning, ahead in plan.items() for days in ahead if days})
        teams_on: dict[tuple[date, int], Optional[str]] = {
            (day, pid): team for day, pid, team in db.execute_sql(TEAMS_SQL, (season, SOURCE, later)).fetchall()
        } if later else {}

        for morning, ahead in plan.items():
            rows = db.execute_sql(ROWS_SQL, (season, SOURCE, morning)).fetchall()
            before = averages.before(morning)
            for days in ahead:
                day = morning + timedelta(days=days)
                night = nights[day]
                players: list[features.ScoredPlayer] = []
                teams = {}
                for pid, team, minutes, *stats, raw in rows:
                    if team not in night.teams or (days and teams_on.get((day, pid), team) != team):
                        continue
                    teams[pid] = team
                    players.append({
                        "player_id": pid,
                        "line": line_of(float(minutes or 0), {k: float(v or 0) for k, v in zip(LINE_KEYS, stats)}),
                        "raw": raw,
                        "age": ages.get(pid),
                        "average": before.get(pid),
                        "had": night.had.get(pid),
                    })
                if not players:
                    continue
                answer = self.engine.scored(morning, day, DEFAULT_POINT_WEIGHTS, players,
                                            steps_of=season if days == 0 else None,
                                            correlation_id=get_correlation_id())
                if not answer.available or answer.score is None:
                    ctx.increment_failed(1, f"engine:{answer.reason}")
                    raise ModelScoreFailed(f"the engine could not score {day} on {morning}'s rows ({answer.reason})")
                self._store(ctx, season, day, days, answer, answer.score, teams)
                ctx.increment_records()
                if days == 0 and answer.steps is None:
                    ctx.log.warning("model_score_no_steps", night=str(day), reason=answer.no_steps)
                yield day, days, answer.steps is not None

    @staticmethod
    def _store(
        ctx: PipelineContext, season: str, day: date, days: int, answer: ScoredNight, score: features.NightScore,
        teams: Mapping[int, str],
    ) -> None:
        """Replace the night's score. Who did what is kept for the night's own morning alone."""
        own = answer.nights if days == 0 else ()
        with db.atomic():
            ModelScore.replace_night(
                day, days, season=season, version=", ".join(answer.versions), players=answer.players,
                played=answer.played, score=dict(score),
                nights=[{**{key: player[key] for key in _SUMMARY}, "team": teams[player["player_id"]]}
                        for player in own] if own else None,
                steps=dict(answer.steps) if answer.steps else None, pipeline_run_id=ctx.run_id,
            )
            if own:
                NightLine.replace_night(day, season, [
                    {"player_id": player["player_id"], "team": teams[player["player_id"]], "chance": player["chance"],
                     "projected": player["line"], "actual": player["had"], "steps": player["steps"]}
                    for player in own
                ])

    @staticmethod
    def _tell(ctx: PipelineContext, season: str, first_time: set[date]) -> None:
        """Record what the newest night says is wrong with the model. Only for a night scored for the first time: a
        correction is not news."""
        nights = stored_nights(season)
        if not nights or nights[-1].game_date not in first_time:
            return
        found = {finding.key: finding.title for finding in findings(nights)}
        if found:
            ctx.log.info("model_findings", findings=found)
        ops_checks.model_scored(nights[-1].game_date, found, lately_found(nights))
