"""
What the live projection is built from, loaded once.

- **box scores**: this season's regular-season lines through the day
  (nba.player_game_stats). A game of the day itself has lines only once it is
  over (the live-stats run writes them at the final, the night's batch then
  the NBA's game log), so those are the day's games already played
  (`finished`), and the model counts them so;
- **the schedule**: every team's regular-season games from the morning on
  (nba.games);
- **the preseason projection**: the latest source='cv' snapshot, ESPN's where
  Court Vision has none (nba.player_projections). The live projection is
  written to the same table under its own source and never reads itself;
- **where a player is now**: the latest player-profiles run, for a projected
  player who has not played yet and for one traded since his last game;
- **ages**: last season's nba.player_history row plus a year, the birthdate
  where there is none;
- **positions**: nba.players.position, which weighs a missing teammate's minutes
  by how close he plays;
- **what is known about an absence**: the availability pipeline's verdicts
  (nba.player_availability), each read for the game it is about (`read_feed`).
  One for his team's next game rules him out of it (with ESPN's expected return
  date when it gives one), or carries a status with its chance from the newest
  adopted table in nba.status_chances, for his role, the hand-set one where it
  has none (services.status_refit refits it every morning). One for a game that
  is over says only whether the reports had him out of it, which with whether
  his team has filed its report for the next (nba.availability_reports) is what
  the model reads where no status stands (`Word`);
- **the curated absences**: return dates and seasons written off in
  nba.projection_adjustments;
- **the season's notes**: each player's live `scope='season'` row of
  nba.projection_adjustments, and how it stands this morning
  (services.live_notes). The games part of a note in force is believed over
  the feed's return date; its role part goes to the model as it is.

`load_inputs` reads the notes written by hand alone.

Since step 6a of "Facts in Python, processing in Rust" the stored projection
is built by the pricing engine, which makes these same reads itself
(features, `engine/src/load.rs`: a change to a read here is a change there).
What still loads them in this service: the morning pipeline, for what it waits
on before it asks the engine (last night's box scores, the season's edges);
the analyst, for the facts beside the engine's reading of the season (the box
scores a read is shown, what the projection was told about an absence, how a
note stands); and the projections editor, for how a note stands.

Since step 6c no model runs in this service. The Python copy of the live model
lives in `fits/`, outside the image, for the offline fits and the checks of the
engine against it; what it needs beyond these reads (the fitted coefficients,
the analyst's notes laid under the ones written by hand, the season as the
model reads it) is loaded there (`fits/live_projection_rows.py`).
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Iterable, Mapping, Optional, Sequence

import pytz

from db.base import db
from cv_core.db.models.nba import (
    AvailabilityReport,
    Game,
    Player,
    PlayerAvailability,
    PlayerGameStats,
    PlayerHistory,
    PlayerProfile,
    PlayerProjection,
    ProjectionAdjustment,
)
from cv_core.db.models.nba.projection_adjustments import SCOPE_SEASON
from services.live_notes import Note, RoleNote, Standing, role_note, standing
from services.live_projection_shapes import LINE_KEYS, Availability, BoxLine, Prior, Word
from services.projection_inputs import PROFILE_RUN_SLACK
from services.projection_shapes import season_label, season_start
from services.status_table import StatusTable, adopted_table, is_regular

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
    """The facts of one morning: everything the live projection is built from."""

    season: str
    as_of: date
    lines: list[BoxLine]
    ahead: dict[str, list[date]]
    priors: dict[int, Prior]
    prior_source: Optional[str]
    prior_as_of: Optional[date]
    teams: dict[int, str]
    ages: dict[int, float]
    known: dict[int, Availability] = field(default_factory=dict)
    positions: dict[int, str] = field(default_factory=dict)
    # Every live season note, how each stands this morning, and the role part of those in force
    notes: dict[int, Note] = field(default_factory=dict)
    standings: dict[int, Standing] = field(default_factory=dict)
    role_notes: dict[int, RoleNote] = field(default_factory=dict)
    # `known` before the notes were laid over it, and each player's last tip: what other notes
    # are laid over (the analyst's under these, a note tried on: `fits/live_projection_rows.py`),
    # and what says how a note stands
    known_before_notes: dict[int, Availability] = field(default_factory=dict)
    last_played: dict[int, datetime] = field(default_factory=dict)
    # The games of `as_of` already over (lines in), and the recent games whose lines only the
    # live-stats run has written so far (the night's box-score batch has not reached them)
    finished: frozenset[str] = frozenset()
    early: frozenset[str] = frozenset()
    # Each player's standing verdicts with the chance behind each (`read_feed`), and the
    # adopted table they were read with (its nba.status_chances id; None: the hand-set chances alone)
    statuses: dict[int, tuple[tuple[date, Optional[float]], ...]] = field(default_factory=dict)
    status_table: Optional[int] = None
    # What the injury reports have and have not said of each player's next game (`read_feed`)
    words: dict[int, Word] = field(default_factory=dict)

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


def player_positions() -> dict[int, str]:
    """Player -> his position letters (nba.players.position), for those that have one."""
    return {pid: pos for pid, pos in Player.select(Player.id, Player.position)
            .where(Player.position.is_null(False)).tuples() if pos.strip()}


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


@dataclass
class Feed:
    """The availability feed as a morning reads it (`read_feed`)."""

    out: dict[int, Optional[date]] = field(default_factory=dict)        # ruled out of his next game -> his return
    statuses: dict[int, tuple[tuple[date, Optional[float]], ...]] = field(default_factory=dict)
    words: dict[int, Word] = field(default_factory=dict)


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


def filed_for(as_of: date) -> set[tuple[date, int]]:
    """Every (game date, player) the NBA's injury reports name from the day on."""
    R = AvailabilityReport
    return set(
        R.select(R.game_date, R.player).distinct()
        .where((R.game_date >= as_of) & (R.source == "nba_report"))
        .tuples()
    )


def read_feed(
    as_of: date,
    verdicts: Iterable[FeedVerdict],
    filed: Iterable[tuple[date, int]],
    lines: Sequence[BoxLine],
    teams: Mapping[int, str],
    ahead: Mapping[str, Sequence[date]],
    table: StatusTable,
) -> Feed:
    """What the feed says of each player's games ahead, every verdict read for the game it is about.

    A verdict on his team's last game, or on any the box score has settled, is spent: it says whether
    he was listed for that game (`LISTED`; not one his coach left out) and nothing of the next. The
    newest one after it, up to his team's next game and no older than `VERDICT_FRESH`, speaks for the
    next: "out" rules him out of it, with its expected return when that is still to come; any other
    status sets its chance for his role (`StatusTable.chance`). ESPN fantasy's OUT for a player who
    was already out of the last game is that game's, still standing, and is not heard. A verdict on a
    later game sets that game's chance alone: 0 for "out".

    Every player on a team the feed followed through its last game, or that has filed for its next
    (`filed`), also gets a `Word`.
    """
    on = teams_now(lines, teams)
    last: dict[str, date] = {}
    minutes: dict[int, list[tuple[date, float]]] = defaultdict(list)
    for line in lines:
        last[line.team] = max(line.game_date, last.get(line.team, line.game_date))
        minutes[line.player_id].append((line.game_date, line.minutes))
    following: dict[str, date] = {}
    for team, days in ahead.items():
        days = [d for d in days if d >= as_of and (team not in last or d > last[team])]
        if days:
            following[team] = min(days)
    said: dict[int, list[FeedVerdict]] = defaultdict(list)
    followed: set[str] = set()
    for v in verdicts:
        said[v.player_id].append(v)
        team = on.get(v.player_id)
        if team in last and v.day == last[team]:
            followed.add(team)
    reported = {on[pid] for day, pid in filed if pid in on and following.get(on[pid]) == day}

    feed = Feed()
    for pid, team in on.items():
        following_day, last_day = following.get(team), last.get(team)
        if following_day is None:
            continue
        was_out, now, later = False, None, []
        for v in sorted(said.get(pid, ()), key=lambda v: v.day):
            if last_day is not None and v.day < last_day:
                continue
            if v.day == last_day or (v.final and v.day < following_day):
                was_out = v.verdict in LISTED and v.reason != COACH
            elif v.day < as_of - VERDICT_FRESH:
                continue
            elif v.day <= following_day:
                now = v
            else:
                later.append(v)
        if now is not None and now.verdict == "out" and now.decided_by == FLOOR and was_out:
            now = None
        # the day his verdicts and his role are read on: tomorrow, once his team's game of the day is over
        day = as_of + timedelta(days=1) if last_day == as_of else as_of
        regular = is_regular(minutes.get(pid, ()), day)
        status = [(v.day, 0.0 if v.verdict == "out" else table.chance(v.verdict, regular)) for v in later]
        if now is not None and now.verdict == "out":
            back = now.expected_return
            feed.out[pid] = back if (back is not None and back >= day) else None
        elif now is not None:
            status.insert(0, (now.day, table.chance(now.verdict, regular)))
        if any(chance is not None for _day, chance in status):
            feed.statuses[pid] = tuple(status)
        if team in followed or team in reported:
            feed.words[pid] = Word(was_out=was_out, filed=team in reported,
                                       available=now is not None and now.verdict == "available")
    return feed


def known_absences(
    season: str, as_of: date, played: set[int], out: Mapping[int, Optional[date]]
) -> dict[int, Availability]:
    """What the availability feed and the curated notes say of a player's absence beyond the box scores.

    `out` is who the feed rules out of his team's next game, and his expected return (`Feed.out`). A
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
    """A stored season note as the model reads it."""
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
        "role_notes": {pid: role_note(note) for pid, note in notes.items() if standings[pid].role},
    }


def load_inputs(season: str, as_of: date) -> LiveInputs:
    """One trip to the database for everything the live projection reads, with the
    notes written by hand. The analyst's are not among them: the engine lays those under
    them itself when a build is asked for with them."""
    through = as_of + timedelta(days=1)
    lines = box_lines(season, through)
    source, prior_as_of, priors = preseason_priors(season)
    tips = last_tips(lines, season, through)
    teams = current_teams()
    ahead = games_ahead(season, as_of)
    table = adopted_table()
    feed = read_feed(as_of, feed_verdicts(as_of), filed_for(as_of), lines, teams, ahead, table)
    known = known_absences(season, as_of, {l.player_id for l in lines}, feed.out)
    return LiveInputs(
        season=season, as_of=as_of, lines=lines, ahead=ahead,
        priors=priors, prior_source=source, prior_as_of=prior_as_of,
        teams=teams, ages=player_ages(season, as_of), positions=player_positions(),
        known_before_notes=known, last_played=tips,
        finished=frozenset(l.game_id for l in lines if l.game_date == as_of),
        early=live_written_games(season, early_since(season, as_of)),
        statuses=feed.statuses, status_table=table.id, words=feed.words,
        **noted_inputs(known, season_notes(season), as_of, tips),
    )
