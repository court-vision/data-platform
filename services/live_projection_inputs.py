"""
What this platform reads of a morning the live projection is priced on, loaded once.

The projection itself is the pricing engine's, which makes its own reads (features,
`engine/src/load.rs`: a rule changed here is changed there). These are the ones this platform
decides something on: when a morning may be built (last night's box scores, the season's edges),
what the analyst's reads are shown (the box scores, what is known of an absence), and how a note
stands.

- **box scores**: this season's regular-season lines through the day
  (nba.player_game_stats). A game of the day itself has lines only once it is
  over (the live-stats run writes them at the final, the night's batch then
  the NBA's game log), so those are the day's games already played;
- **the schedule**: every team's regular-season games from the morning on
  (nba.games);
- **the preseason projection**: the latest source='cv' snapshot, ESPN's where
  Court Vision has none (nba.player_projections). The live projection is
  written to the same table under its own source and never reads itself;
- **where a player is now**: the latest player-profiles run, for a projected
  player who has not played yet and for one traded since his last game;
- **who is ruled out**: the availability pipeline's verdicts
  (nba.player_availability), each read for the game it is about (`ruled_out`);
- **the curated absences**: return dates and seasons written off in
  nba.projection_adjustments;
- **the season's notes**: each player's live `scope='season'` row of
  nba.projection_adjustments, and how it stands this morning
  (services.live_notes). The games part of a note in force is believed over
  the feed's return date.

`load_inputs` reads the notes written by hand alone.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Iterable, Mapping, Optional, Sequence

import pytz

from db.base import db
from cv_core.db.models.nba import (
    Game,
    PlayerAvailability,
    PlayerGameStats,
    PlayerHistory,
    PlayerProfile,
    PlayerProjection,
    ProjectionAdjustment,
)
from cv_core.db.models.nba.projection_adjustments import SCOPE_SEASON
from services.live_notes import Note, Standing, standing
from services.live_projection_shapes import LINE_KEYS, Availability, BoxLine, Prior
from services.projection_inputs import PROFILE_RUN_SLACK
from services.projection_shapes import season_label, season_start

PRIOR_SOURCES = ("cv", "espn")              # the preseason projection, in order of preference
# A verdict older than this says nothing about today
VERDICT_FRESH = timedelta(days=2)
# How far back a team's last game is looked for in the feed: past the All-Star break
LAST_GAME_WITHIN = timedelta(days=10)
# The verdicts on a game that explain why he missed it, or nearly did
LISTED = frozenset({"out", "doubtful", "questionable"})
# The box score's reason for a player his coach left off the active list: no injury report says so
COACH = "INACTIVE_COACH"
# ESPN fantasy's own status keeps a player OUT after his team's game until ESPN looks at him again
FLOOR = "espn_fantasy"
EASTERN = pytz.timezone("US/Eastern")
# When a game with no start time on the schedule is taken to have tipped, ET
DEFAULT_TIP = time(19, 0)


@dataclass
class LiveInputs:
    """The facts of one morning."""

    season: str
    as_of: date
    lines: list[BoxLine]
    ahead: dict[str, list[date]]
    priors: dict[int, Prior]
    prior_source: Optional[str]
    prior_as_of: Optional[date]
    teams: dict[int, str]
    known: dict[int, Availability] = field(default_factory=dict)
    # Every live season note, and how each stands this morning
    notes: dict[int, Note] = field(default_factory=dict)
    standings: dict[int, Standing] = field(default_factory=dict)
    # `known` before the notes were laid over it, and each player's last tip, which says how a note stands
    known_before_notes: dict[int, Availability] = field(default_factory=dict)
    last_played: dict[int, datetime] = field(default_factory=dict)
    # The recent games whose lines only the live-stats run has written so far (the night's
    # box-score batch has not reached them)
    early: frozenset[str] = frozenset()

    @property
    def newest_line(self) -> Optional[date]:
        return max((l.game_date for l in self.lines), default=None)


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


# The live-stats pipeline (pipelines/live_game_stats.py), named here: that package imports this module
LIVE_STATS_PIPELINE = "live_game_stats"
# How far back `live_written_games` looks: a night the box-score batch has still not reached
EARLY_DAYS = 3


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


def early_since(season: str, as_of: date) -> date:
    """Where `live_written_games` starts: `EARLY_DAYS` back, or the last game day before `as_of`
    when that is further (after a break), so the night the morning waits on is always in it."""
    # Imported here: the pipelines package imports this module on its way up
    from pipelines.daily_rankings import last_game_day

    since = as_of - timedelta(days=EARLY_DAYS)
    last = last_game_day(as_of, season)
    return min(since, last) if last else since


def teams_now(lines: Sequence[BoxLine], teams: Mapping[int, str]) -> dict[int, str]:
    """Each player's team as the model projects him (`build_morning`): his current profile's, else
    his latest line's."""
    # his latest line by (game_date, game_id), the order `build_morning` reads them in, whatever
    # order the rows came in
    effective: dict[int, tuple[tuple[date, str], str]] = {}
    for line in lines:
        seen = effective.get(line.player_id)
        at = (line.game_date, line.game_id)
        if seen is None or at > seen[0]:
            effective[line.player_id] = (at, line.team)
    on = {pid: team for pid, (_at, team) in effective.items()}
    on.update(teams)
    return on


def games_ahead(season: str, from_day: date) -> dict[str, list[date]]:
    # Imported here: the pipelines package imports this module on its way up
    from pipelines.readiness import REGULAR_SEASON_PREFIX

    out: dict[str, list[date]] = {}
    query = (
        Game.select(Game.game_date, Game.home_team, Game.away_team)
        .where((Game.season == season) & (Game.game_date >= from_day)
               & Game.game_id.startswith(REGULAR_SEASON_PREFIX))
        .tuples()
    )
    for day, home, away in query:
        for team in (home, away):
            if team:
                out.setdefault(team, []).append(day)
    return {team: sorted(days) for team, days in out.items()}


def preseason_priors(season: str) -> tuple[Optional[str], Optional[date], dict[int, Prior]]:
    """The newest preseason projection: (its source, its date, each player's)."""
    for source in PRIOR_SOURCES:
        rows = PlayerProjection.latest_for_season(season, source=source)
        priors = {
            r.player_id: Prior(
                # No games is not zero games: the model then leans neither way
                minutes=float(r.min), games=float(r.projected_gp) if r.projected_gp is not None else None,
                per_game={k: float(getattr(r, k) or 0) for k in LINE_KEYS},
            )
            for r in rows if r.min is not None and float(r.min) > 0
        }
        if priors:
            return source, max(r.as_of_date for r in rows), priors
    return None, None, {}


def current_teams() -> dict[int, str]:
    """Player -> team, from the profiles the latest player-profiles run touched."""
    profiles = list(PlayerProfile.select(PlayerProfile.player, PlayerProfile.team, PlayerProfile.updated_at).tuples())
    latest = max((updated for _pid, _team, updated in profiles if updated), default=None)
    if latest is None:
        return {}
    return {pid: team for pid, team, updated in profiles if team and updated and updated >= latest - PROFILE_RUN_SLACK}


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


@dataclass(frozen=True)
class FeedVerdict:
    """One row of nba.player_availability: what the feed settled on for a player and a game date."""

    player_id: int
    day: date
    verdict: str
    final: bool = False                         # the box score has spoken
    decided_by: Optional[str] = None
    reason: Optional[str] = None
    expected_return: Optional[date] = None


def feed_verdicts(as_of: date) -> list[FeedVerdict]:
    """Every verdict since the earliest last game a team can have had, by player and date."""
    A = PlayerAvailability
    rows = (
        A.select(A.player, A.game_date, A.verdict, A.final, A.decided_by, A.reason, A.expected_return)
        .where(A.game_date >= as_of - LAST_GAME_WITHIN)
        .order_by(A.player, A.game_date)
        .tuples()
    )
    return [FeedVerdict(*row) for row in rows]


def ruled_out(
    as_of: date,
    verdicts: Iterable[FeedVerdict],
    lines: Sequence[BoxLine],
    teams: Mapping[int, str],
    ahead: Mapping[str, Sequence[date]],
) -> dict[int, Optional[date]]:
    """Who the feed rules out of his team's next game, and when he is expected back.

    A verdict on his team's last game, or on any the box score has settled, is spent: it says whether
    he was listed for that game (`LISTED`; not one his coach left out) and nothing of the next. The
    newest one after it, up to his team's next game and no older than `VERDICT_FRESH`, speaks for the
    next: "out" rules him out of it, with its expected return when that is still to come. ESPN fantasy's
    OUT for a player who was already out of the last game is that game's, still standing, and is not heard.
    """
    last: dict[str, date] = {}
    for line in lines:
        last[line.team] = max(line.game_date, last.get(line.team, line.game_date))
    following: dict[str, date] = {}
    for team, days in ahead.items():
        days = [d for d in days if d >= as_of and (team not in last or d > last[team])]
        if days:
            following[team] = min(days)
    said: dict[int, list[FeedVerdict]] = defaultdict(list)
    for v in verdicts:
        said[v.player_id].append(v)

    out: dict[int, Optional[date]] = {}
    for pid, team in teams_now(lines, teams).items():
        following_day, last_day = following.get(team), last.get(team)
        if following_day is None:
            continue
        was_out, now = False, None
        for v in sorted(said.get(pid, ()), key=lambda v: v.day):
            if last_day is not None and v.day < last_day:
                continue
            if v.day == last_day or (v.final and v.day < following_day):
                was_out = v.verdict in LISTED and v.reason != COACH
            elif as_of - VERDICT_FRESH <= v.day <= following_day:
                now = v
        if now is None or now.verdict != "out" or (now.decided_by == FLOOR and was_out):
            continue
        # the day his verdicts are read on: tomorrow, once his team's game of the day is over
        day = as_of + timedelta(days=1) if last_day == as_of else as_of
        back = now.expected_return
        out[pid] = back if (back is not None and back >= day) else None
    return out


def known_absences(
    season: str, as_of: date, played: set[int], out: Mapping[int, Optional[date]]
) -> dict[int, Availability]:
    """What the availability feed and the curated notes say of a player's absence beyond the box scores.

    `out` is who the feed rules out of his team's next game, and his expected return (`ruled_out`). A
    preseason adjustment's return date stands in where the feed gives none, and its season of no games
    is believed until he plays. The season's own notes are laid over this afterwards (`with_notes`).
    """
    known = {pid: Availability(out_next=True, return_date=back) for pid, back in out.items()}
    for adj in ProjectionAdjustment.active_for(season):
        pid = adj.player_id
        have = known.get(pid)
        gone = adj.games is not None and int(adj.games) == 0 and pid not in played
        back = adj.return_date if (adj.return_date is not None and adj.return_date >= as_of) else None
        if not gone and back is None:
            continue
        known[pid] = Availability(
            out_next=have.out_next if have else False,
            return_date=(have.return_date if (have and have.return_date) else back),
            out_for_season=gone,
        )
    return known


def eastern(utc_naive: datetime) -> datetime:
    """A stored UTC timestamp as Eastern wall-clock time."""
    return pytz.utc.localize(utc_naive).astimezone(EASTERN).replace(tzinfo=None)


def note_of(record: ProjectionAdjustment) -> Note:
    """A stored season note as it is read on a morning."""
    return Note(
        id=record.id, player_id=record.player_id, kind=record.kind,
        written=eastern(record.created_at), review_date=record.review_date,
        minutes=float(record.minutes) if record.minutes is not None else None,
        usage=float(record.usage) if record.usage is not None else None,
        games=int(record.games) if record.games is not None else None,
        return_date=record.return_date, until_date=record.until_date,
        depends_on=record.depends_on_player_id,
    )


def season_notes(season: str) -> dict[int, Note]:
    """Every player's live season note."""
    return {rec.player_id: note_of(rec) for rec in ProjectionAdjustment.active_for(season, SCOPE_SEASON)}


def last_tips(lines: Iterable[BoxLine], season: str, before: date) -> dict[int, datetime]:
    """Each player's most recent game before the morning, as the Eastern time it tipped."""
    latest: dict[int, tuple[date, str]] = {}
    for line in lines:
        have = latest.get(line.player_id)
        if have is None or line.game_date > have[0]:
            latest[line.player_id] = (line.game_date, line.game_id)
    return _tips(latest, season, before)


def tips_of(player_ids: Iterable[int], season: str, before: date) -> dict[int, datetime]:
    """`last_tips` for a few players, without loading the season's box scores:
    what the editor reads to say how a note stands."""
    wanted = sorted(set(player_ids))
    if not wanted:
        return {}
    G = PlayerGameStats
    latest: dict[int, tuple[date, str]] = {}
    rows = (
        G.select(G.player, G.game_date, G.game)
        .where(G.player.in_(wanted) & (G.season == season) & (G.season_type == "regular")
               & (G.game_date < before) & G.game.is_null(False))
        .tuples()
    )
    for pid, day, game_id in rows:
        have = latest.get(pid)
        if have is None or day > have[0]:
            latest[pid] = (day, game_id)
    return _tips(latest, season, before)


def tips_through(player_ids: Iterable[int], season: str, day: date) -> dict[int, datetime]:
    """`tips_of` through `day`: a game of the day counts once it is over (its lines are in), as the
    projection's own inputs read the season (`load_inputs`), so how a note stands here is how the
    model applies it."""
    return tips_of(player_ids, season, day + timedelta(days=1))


def _tips(latest: Mapping[int, tuple[date, str]], season: str, before: date) -> dict[int, datetime]:
    wanted = sorted({game_id for _day, game_id in latest.values()})
    starts = dict(
        Game.select(Game.game_id, Game.start_time_et)
        .where(Game.game_id.in_(wanted) & (Game.season == season) & (Game.game_date < before))
        .tuples()
    ) if wanted else {}
    return {pid: datetime.combine(day, starts.get(game_id) or DEFAULT_TIP) for pid, (day, game_id) in latest.items()}


def with_notes(
    known: Mapping[int, Availability], notes: Mapping[int, Note], standings: Mapping[int, Standing]
) -> dict[int, Availability]:
    """`known` with the games part of every note in force laid over it.

    A note is the considered reading ("re-evaluated in two weeks" is not "back
    in two weeks"), so its return date is believed over the feed's, and it says
    he is out now even when his last game was last night. The feed still rules
    him out of his team's next game on its own.
    """
    out = dict(known)
    for pid, note in notes.items():
        if not standings[pid].games:
            continue
        have = out.get(pid)
        out[pid] = Availability(
            out_next=have.out_next if have else False,
            return_date=None if note.out_for_season else note.return_date,
            out_for_season=note.out_for_season,
            out_now=True,
        )
    return out


def noted_inputs(
    known: Mapping[int, Availability], notes: Mapping[int, Note], as_of: date, last_played: Mapping[int, datetime]
) -> dict:
    """The fields of `LiveInputs` that follow from the season's notes."""
    standings = {pid: standing(note, as_of, last_played) for pid, note in notes.items()}
    return {
        "known": with_notes(known, notes, standings),
        "notes": dict(notes),
        "standings": standings,
    }


def load_inputs(season: str, as_of: date) -> LiveInputs:
    """One trip to the database for the facts of a morning, with the notes written by hand.
    The analyst's are not among them: the engine lays those under them itself when a build is
    asked for with them."""
    through = as_of + timedelta(days=1)
    lines = box_lines(season, through)
    source, prior_as_of, priors = preseason_priors(season)
    tips = last_tips(lines, season, through)
    teams = current_teams()
    ahead = games_ahead(season, as_of)
    out = ruled_out(as_of, feed_verdicts(as_of), lines, teams, ahead)
    known = known_absences(season, as_of, {l.player_id for l in lines}, out)
    return LiveInputs(
        season=season, as_of=as_of, lines=lines, ahead=ahead,
        priors=priors, prior_source=source, prior_as_of=prior_as_of, teams=teams,
        known_before_notes=known, last_played=tips,
        early=live_written_games(season, early_since(season, as_of)),
        **noted_inputs(known, season_notes(season), as_of, tips),
    )
