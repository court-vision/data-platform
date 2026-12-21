"""
What the live projection is built from, loaded once (services.live_projection_model).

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
  by how close he plays (`Positions`);
- **what is known about an absence**: the availability pipeline's newest verdict
  for each player (nba.player_availability: ruled out, and ESPN's expected
  return date when it gives one), and the curated return dates and seasons
  written off in nba.projection_adjustments;
- **the other statuses**: each player's standing verdicts (the backend's caps
  read the same ones) with the chance behind each from the newest adopted
  table in nba.status_chances, for his role, the hand-set one where it has
  none (`standing_statuses`; services.status_refit refits it every morning);
- **the season's notes**: each player's live `scope='season'` row of
  nba.projection_adjustments, and how it stands this morning
  (services.live_notes). The games part of a note in force is believed over
  the feed's return date; its role part goes to the model as it is.

`load_inputs` reads the notes written by hand alone. The analyst's own
(`scope='analyst'`) are laid under them by `with_analyst_notes`, which is what
the live projection reads once the analyst is live (`settings.analyst_live`).

Since step 6a of "Facts in Python, processing in Rust" the stored projection
is built by the pricing engine, which makes these same reads itself
(features, `engine/src/load.rs`: a change to a read here is a change there).
What still loads them in this service: the morning pipeline, for what it waits
on before it asks the engine (last night's box scores, the season's edges);
the analyst, for its screen's reading of the season; the offline fits; and
the checks of the engine against the Python model, which stays until the
plan's step 6c.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Collection, Iterable, Mapping, Optional, Sequence

import pytz
from peewee import fn

from db.base import db
from db.models.nba import (
    Game,
    Player,
    PlayerAvailability,
    PlayerGameStats,
    PlayerHistory,
    PlayerProfile,
    PlayerProjection,
    ProjectionAdjustment,
)
from db.models.nba.projection_adjustments import SCOPE_ANALYST, SCOPE_SEASON
from services.live_notes import Note, RoleNote, Standing, role_note, standing
from services.live_projection_model import (
    LINE_KEYS,
    Availability,
    BoxLine,
    Coefficients,
    Morning,
    Positions,
    Prior,
    build_morning,
)
from services.projection_inputs import PROFILE_RUN_SLACK
from services.status_table import StatusTable, adopted_table, is_regular
from services.projection_model import season_label, season_start

COEFFICIENTS_PATH = Path(__file__).resolve().parent.parent / "static" / "live_projection_coefficients.json"
PRIOR_SOURCES = ("cv", "espn")              # the preseason projection, in order of preference
# A verdict older than this says nothing about today
VERDICT_FRESH = timedelta(days=2)
EASTERN = pytz.timezone("US/Eastern")
# When a game with no start time on the schedule is taken to have tipped, ET
DEFAULT_TIP = time(19, 0)


@lru_cache(maxsize=1)
def load_coefficients(path: str = str(COEFFICIENTS_PATH)) -> Coefficients:
    return Coefficients.from_json(json.loads(Path(path).read_text()))


def projection_version(coeffs: Coefficients, status_table: Optional[int]) -> str:
    """What a row's `raw.version` says it was built with: the coefficients, and the status table
    read (`+status-<its id>`, `+status-fixed` for the hand-set chances alone). The engine names
    its rows the same way."""
    return f"{coeffs.version}+status-{'fixed' if status_table is None else status_table}"


@dataclass
class LiveInputs:
    """Everything `services.live_projection_model` needs for one morning."""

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
    # `known` before the notes were laid over it, and each player's last tip: what
    # the editor needs to try a note on (services.projection_notes)
    known_before_notes: dict[int, Availability] = field(default_factory=dict)
    last_played: dict[int, datetime] = field(default_factory=dict)
    # The games of `as_of` already over (lines in), and the recent games whose lines only the
    # live-stats run has written so far (the night's box-score batch has not reached them)
    finished: frozenset[str] = frozenset()
    early: frozenset[str] = frozenset()
    # Each player's standing verdicts with the chance behind each (`standing_statuses`), and the
    # adopted table they were read with (its nba.status_chances id; None: the hand-set chances alone)
    statuses: dict[int, tuple[tuple[date, Optional[float]], ...]] = field(default_factory=dict)
    status_table: Optional[int] = None
    # The standing verdicts they were read from (`standing_verdicts`), kept so a table adopted
    # later prices the same verdicts the known absences were read with (`with_statuses`)
    verdicts: tuple[tuple[int, date, str], ...] = ()

    def with_note(self, player_id: int, note: Optional[Note]) -> "LiveInputs":
        """These inputs with one player's season note replaced by `note` (None: with none)."""
        notes = {pid: n for pid, n in self.notes.items() if pid != player_id}
        if note is not None:
            notes[player_id] = note
        return replace(self, **noted_inputs(self.known_before_notes, notes, self.as_of, self.last_played))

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


def turned_players(lines: Sequence[BoxLine], teams: Mapping[int, str], done: Iterable[str]) -> set[int]:
    """The players whose team's game of the day is over: by his current profile's team, else his
    latest line's (the team the model projects him under, `build_morning`)."""
    done = set(done)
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
    return {pid for pid, team in on.items() if team in done}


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


def morning_of(inputs: LiveInputs, coeffs: Coefficients, day: Optional[date] = None) -> Morning:
    """The season as the model reads it on `day` (the inputs' morning when not given),
    with each missing teammate's minutes weighed by position under `coeffs`."""
    return build_morning(
        inputs.lines, inputs.priors, inputs.ahead, day or inputs.as_of, teams=inputs.teams, ages=inputs.ages,
        positions=Positions(inputs.positions, coeffs.position_lift), finished=inputs.finished,
    )


def out_verdicts(day: date) -> dict[int, Optional[date]]:
    """The players whose newest verdict of the two days through `day` is "out", with its
    expected return date when that is not before `day`."""
    A = PlayerAvailability
    newest = (
        A.select(A.player, fn.MAX(A.game_date).alias("day"))
        .where((A.game_date <= day) & (A.game_date >= day - VERDICT_FRESH))
        .group_by(A.player)
    )
    rows = (
        A.select(A.player, A.verdict, A.expected_return)
        .join(newest, on=((A.player == newest.c.player_id) & (A.game_date == newest.c.day)))
        .where(A.verdict == "out")
        .tuples()
    )
    return {pid: back if (back is not None and back >= day) else None for pid, _verdict, back in rows}


def known_absences(
    season: str, as_of: date, played: set[int], turned: Collection[int] = ()
) -> dict[int, Availability]:
    """What the availability feed and the curated notes say beyond the box scores.

    The newest verdict of the last two days per player: "out" rules him out of
    his team's next game, and its expected return date is kept when it is still
    to come. A player in `turned` is one whose team's game of the day is over:
    his verdicts are read as the next day will read them, so a verdict the
    NBA's report already wrote for tomorrow's game counts. A preseason
    adjustment's return date stands in where the feed gives none, and its
    season of no games is believed until he plays. The season's own notes are
    laid over this afterwards (`with_notes`).
    """
    turned = set(turned)
    today = out_verdicts(as_of)
    tomorrow = out_verdicts(as_of + timedelta(days=1)) if turned else {}
    out: dict[int, Availability] = {}
    for pid, back in today.items():
        if pid not in turned:
            out[pid] = Availability(out_next=True, return_date=back)
    for pid, back in tomorrow.items():
        if pid in turned:
            out[pid] = Availability(out_next=True, return_date=back)
    for adj in ProjectionAdjustment.active_for(season):
        pid = adj.player_id
        have = out.get(pid)
        gone = adj.games is not None and int(adj.games) == 0 and pid not in played
        back = adj.return_date if (adj.return_date is not None and adj.return_date >= as_of) else None
        if not gone and back is None:
            continue
        out[pid] = Availability(
            out_next=have.out_next if have else False,
            return_date=(have.return_date if (have and have.return_date) else back),
            out_for_season=gone,
        )
    return out


def standing_verdicts(as_of: date) -> list[tuple[int, date, str]]:
    """Every verdict that can still speak for a game, as the backend's caps read them: not older
    than `VERDICT_FRESH`, and either not settled by a box score yet or on a game from today on.
    (player, date, verdict), by player and date."""
    A = PlayerAvailability
    return list(
        A.select(A.player, A.game_date, A.verdict)
        .where((A.game_date >= as_of - VERDICT_FRESH) & ((A.final == False) | (A.game_date >= as_of)))  # noqa: E712
        .order_by(A.player, A.game_date)
        .tuples()
    )


def standing_statuses(
    as_of: date,
    verdicts: Iterable[tuple[int, date, str]],
    lines: Sequence[BoxLine],
    turned: Collection[int],
    table: StatusTable,
) -> dict[int, tuple[tuple[date, Optional[float]], ...]]:
    """Each player's standing verdicts (`standing_verdicts`), oldest first, with the chance behind
    each status for his role (`StatusTable.chance`: fitted, else hand-set; None for out and
    available). Only players with a chance among them.

    A player in `turned` (his team's game of the day is over) keeps only the verdicts for a later
    day, and his role counts that game.
    """
    turned = set(turned)
    found: dict[int, list[tuple[date, str]]] = defaultdict(list)
    for pid, day, verdict in verdicts:
        if pid in turned and day <= as_of:
            continue
        found[pid].append((day, verdict))
    minutes: dict[int, list[tuple[date, float]]] = defaultdict(list)
    for line in lines:
        minutes[line.player_id].append((line.game_date, line.minutes))
    out: dict[int, tuple[tuple[date, Optional[float]], ...]] = {}
    for pid, said in found.items():
        regular = is_regular(minutes.get(pid, ()), as_of + timedelta(days=1) if pid in turned else as_of)
        status = tuple((day, table.chance(verdict, regular)) for day, verdict in sorted(said))
        if any(chance is not None for _day, chance in status):
            out[pid] = status
    return out


def status_inputs(
    as_of: date,
    lines: Sequence[BoxLine],
    turned: Collection[int],
    verdicts: Optional[Sequence[tuple[int, date, str]]] = None,
) -> dict:
    """The fields of `LiveInputs` read off the newest adopted status table: `verdicts` (the
    standing verdicts, read now when not given) with the chance behind each."""
    table = adopted_table()
    verdicts = tuple(standing_verdicts(as_of) if verdicts is None else verdicts)
    return {
        "statuses": standing_statuses(as_of, verdicts, lines, turned, table),
        "status_table": table.id,
        "verdicts": verdicts,
    }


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


def with_analyst_notes(inputs: LiveInputs) -> tuple[LiveInputs, int]:
    """`inputs` with the analyst's live notes laid under the notes written by hand,
    and how many of the analyst's are read.

    A player with a note written by hand that is in force is read off that
    one alone: the owner's edits win. Where the owner's note has ended or is
    past its review date it says nothing this morning, and the analyst's is read.
    """
    owners = {pid for pid, found in inputs.standings.items() if found.in_force}
    analyst = {
        record.player_id: note_of(record)
        for record in ProjectionAdjustment.active_for(inputs.season, SCOPE_ANALYST)
        if record.player_id not in owners
    }
    merged = {**inputs.notes, **analyst}
    return replace(inputs, **noted_inputs(inputs.known_before_notes, merged, inputs.as_of, inputs.last_played)), len(analyst)


def load_inputs(season: str, as_of: date) -> LiveInputs:
    """One trip to the database for everything the live projection reads, with the
    notes written by hand. The analyst's are not among them: `with_analyst_notes`."""
    through = as_of + timedelta(days=1)
    lines = box_lines(season, through)
    source, prior_as_of, priors = preseason_priors(season)
    tips = last_tips(lines, season, through)
    teams = current_teams()
    # the players whose team's game of the day is over read their verdicts as tomorrow will
    done = {l.team for l in lines if l.game_date == as_of}
    turned = turned_players(lines, teams, done)
    known = known_absences(season, as_of, {l.player_id for l in lines}, turned=turned)
    return LiveInputs(
        season=season, as_of=as_of, lines=lines, ahead=games_ahead(season, as_of),
        priors=priors, prior_source=source, prior_as_of=prior_as_of,
        teams=teams, ages=player_ages(season, as_of), positions=player_positions(),
        known_before_notes=known, last_played=tips,
        finished=frozenset(l.game_id for l in lines if l.game_date == as_of),
        early=live_written_games(season, early_since(season, as_of)),
        **status_inputs(as_of, lines, turned),
        **noted_inputs(known, season_notes(season), as_of, tips),
    )


def with_statuses(inputs: LiveInputs) -> LiveInputs:
    """`inputs` with the statuses read again off the newest adopted table (the morning's refit
    may have just adopted one). The verdicts are the ones read with the rest, so a verdict
    written since (say questionable to out) cannot meet known absences read before it."""
    done = {l.team for l in inputs.lines if l.game_date == inputs.as_of}
    turned = turned_players(inputs.lines, inputs.teams, done)
    return replace(inputs, **status_inputs(inputs.as_of, inputs.lines, turned, inputs.verdicts))
