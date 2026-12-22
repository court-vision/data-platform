"""
Engine client: the questions this platform asks the pricing engine, which
lives in the features service (steps 6a to 6c of "Facts in Python, processing
in Rust"):

    POST {FEATURES_SERVER_ENDPOINT}/v1/morning        {season, as_of, notes, reading}
    POST {FEATURES_SERVER_ENDPOINT}/v1/morning/try    {season, as_of, analyst_notes, player_id, note}
    POST {FEATURES_SERVER_ENDPOINT}/v1/morning/score  {as_of, game_date, weights, players}
    POST {FEATURES_SERVER_ENDPOINT}/v1/preseason      {target, coefficients, history, espn, adjustments, roster}
    Authorization: Bearer <FEATURES_TOKEN>            (the token the valuation client sends it)

Until step 6a this platform built each morning's live projection with its own
Python model and the engine built the same morning beside it. Now the engine's
build is the one stored, and the Python copy of the model is no part of the
service (it lives in `fits/`, for the offline coefficient fits). This platform
still decides when a morning may be built (pipelines/live_projection.py: the
wait for last night, the day's refit) and writes the rows; the engine reads
the tables itself, as it does for its own state, and works every number out.

- `morning` asks for every player's row for one day, as nba.player_projections
  stores it, on the notes written by hand (`HAND`), with the analyst's under
  them (`ANALYST`), or both from the one read. The morning pipeline stores one
  build under `cv_live`; the analyst stores the pair. Asked with `reading`, the
  answer also carries the season as the engine's model reads it (`Reading`:
  what each player usually plays, how many of his team's games he has missed
  in a row, each team's regulars, the games it has left): what the analyst's
  screen and its reads' packets are made from. Until the plan's step 6c the
  analyst worked that out with this platform's own copy of the model.
- `tried` asks for one player as he stands and as a note would leave him: the
  projections editor's preview.
- `scored` asks how a morning's stored rows did on a night since (the
  model-score pipeline). Like the preseason it reads nothing: this platform
  sends the rows, the box scores and what a stat is worth in points, and gets
  back sums (services.model_scores reads them).
- `preseason` asks for the projection of the season ahead (step 6b). Unlike a
  morning the engine reads nothing for it: this platform sends what it read
  (services.projection_inputs: three seasons of history, ESPN's line, the
  live adjustments resolved to numbers, who is in the league now) with the
  coefficients it fitted, and gets every rostered player's line at each
  stage. The cv-projection pipeline stores the final lines; the projections
  editor shows the stages, and tries an adjustment by asking again with it in
  place.

Never raises. There is no Python answer behind any of them: anything the
service can't answer (not set up, an error, a refusal, a timeout, an answer
that is not the one asked for) comes back unavailable with the reason. The
pipeline fails its run, so the next one asks again; the editor says the
preview, or the page, can't be worked out right now.

An answer is read strictly, because what it carries is stored as the day's
projection in place of the one before: a figure that is missing, null, text or
not finite, a timeline run that is not its six fields, a row of another
morning, or a build with no rows at all makes the whole answer unavailable. So
does a reading that was asked for and is missing, names a player twice, or
leaves out a player a build projects.
Every caller would replace a stored day with what a build holds, so a build
that projects nobody is never handed to one. A preseason answer names every
rostered player once, projected or not, so one that is only part of the
league is told apart and never stored.

The token is never logged: a failure this client did not expect is logged by
its type alone, and `post_features` cuts the token out of what it quotes.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Iterable, Mapping, Optional, Sequence

from core.logging import get_logger
from core.settings import settings as default_settings
from db.models.nba import PlayerProjection
from services.model_scores import Score
from services.projection_shapes import (
    LINE_KEYS,
    RATE_KEYS,
    Adjustment,
    Breakdown,
    Coefficients,
    EspnLine,
    HistoryRow,
    Projection,
)
from services.valuation_client import post_features

MORNING_PATH = "/v1/morning"
TRY_PATH = "/v1/morning/try"
SCORE_PATH = "/v1/morning/score"
LINES_PATH = "/v1/lines"
PRESEASON_PATH = "/v1/preseason"
# Whose notes a build reads
HAND = "hand"
ANALYST = "analyst"
KINDS = (HAND, ANALYST)
# The source every row of a built morning carries; who stores it decides what it is stored under
SOURCE = "cv_live"
# The games a reading carries a player's recent minutes over (the engine's `morning::RECENT_GAMES`)
RECENT_GAMES = 5
# How far a regular's usual minutes may sit from the same player's own record and still be the
# same level. The engine files a regular yet to play at his projection's minutes, and reads him
# as a player at five games of them over five: the last bit can differ, and nothing more
SAME_MINUTES = 1e-9
# The engine reads the season and builds in well under a second; this is for a cold start
MORNING_READ_TIMEOUT_SECONDS = 60.0
# A person is waiting on the preview
TRY_READ_TIMEOUT_SECONDS = 20.0
# A night takes the engine a few milliseconds; the background run that asks can wait
SCORE_READ_TIMEOUT_SECONDS = 20.0
# The engine works a league out in a few milliseconds; a person is waiting on the editor's page
PRESEASON_READ_TIMEOUT_SECONDS = 20.0
# One night of a few hundred players, from a state already built
LINES_READ_TIMEOUT_SECONDS = 10.0
# What reading an answer that is not the shape promised raises. Arithmetic too: JSON can carry a
# number no float holds, and Python's reader takes Infinity
_MALFORMED = (KeyError, TypeError, ValueError, AttributeError, ArithmeticError)


@dataclass(frozen=True)
class Build:
    """One build of a morning: every projected player's row, and what its notes came to."""

    rows: tuple[dict, ...]
    notes: int = 0
    notes_in_force: int = 0
    analyst_notes: int = 0
    known_absences: int = 0

    def stored_as(self, source: str, run_id) -> list[dict]:
        """The rows as `pipelines.live_projection.store` writes them under `source`."""
        return [{**row, "source": source, "pipeline_run_id": run_id} for row in self.rows]

    @classmethod
    def from_answer(cls, data: Any, season: str, as_of: date) -> "Build":
        return cls(
            rows=tuple(_row(row, season, as_of) for row in data["rows"]),
            notes=_whole(data["notes"]),
            notes_in_force=_whole(data["notes_in_force"]),
            analyst_notes=_whole(data["analyst_notes"]),
            known_absences=_whole(data["known_absences"]),
        )


def _row(data: Any, season: str, as_of: date) -> dict:
    """One row of the answer as the columns it is stored in. A row for another season, day or
    source is not this morning's, and anything missing or mistyped raises."""
    if data["season"] != season or date.fromisoformat(data["as_of_date"]) != as_of or data["source"] != SOURCE:
        raise ValueError("a row of another morning")
    raw = data["raw"]
    if not isinstance(raw, dict):
        raise TypeError("raw is not the row's extras")
    # His expected games, unrounded, and the runs they are averaged over: what the analyst's
    # screen, the editor and the daily boards read off the stored row
    _number(raw["games"])
    _runs(raw["timeline"])
    return {
        "player": _whole(data["player"]),
        "season": season,
        "as_of_date": as_of,
        **{key: _number(data[key]) for key in PlayerProjection.STAT_KEYS},
        "projected_gp": _whole(data["projected_gp"]),
        "raw": raw,
    }


def _number(value: Any) -> float:
    """A number sent as one: a figure that is missing, null, text or not finite is a mistake,
    not a zero. So is a whole number too large for a float, which JSON can carry."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("not a number")
    try:
        finite = math.isfinite(value)
    except OverflowError:
        finite = False
    if not finite:
        raise TypeError("not a number")
    return float(value)


def _whole(value: Any) -> int:
    """A whole number sent as one (JSON has no integers: 12.0 is 12, 12.5 is a mistake)."""
    if _number(value) != int(value):
        raise TypeError("not a whole number")
    return int(value)


def _runs(timeline: Any) -> tuple[tuple, ...]:
    """A timeline's runs of alike games, each read strictly: first day, last day, games, chance,
    minutes, usage. A run with a field missing, one too many, or a figure that is not a number
    (the engine sends a figure it could not work out as null) raises."""
    if not isinstance(timeline, list):
        raise TypeError("a timeline is a list of runs")
    runs = []
    for run in timeline:
        if not isinstance(run, list) or len(run) != 6:
            raise TypeError("a run is six fields")
        first, last, games, chance, minutes, usage = run
        runs.append((date.fromisoformat(first), date.fromisoformat(last), _whole(games),
                     _number(chance), _number(minutes), _number(usage)))
    return tuple(runs)


def _count(value: Any) -> int:
    """A whole number that counts something: never negative."""
    count = _whole(value)
    if count < 0:
        raise ValueError("a count below zero")
    return count


def _flag(value: Any) -> bool:
    """A yes or a no sent as one: a 1, a 0 or a missing answer is a mistake."""
    if not isinstance(value, bool):
        raise TypeError("not a yes or a no")
    return value


def _team(value: Any) -> str:
    if not isinstance(value, str) or not value:
        raise TypeError("not a team")
    return value


@dataclass(frozen=True)
class PlayerRead:
    """One player as the engine's model reads him on a morning."""

    player_id: int
    team: Optional[str]                     # the team it projects him under
    games_played: int                       # this season
    # His established minutes a game: this season's, with his preseason projection counted as
    # five games more. What makes a regular, and what a teammate's absence is weighed by
    usual_minutes: float
    last_minutes: tuple[float, ...]         # his last games this season, `RECENT_GAMES` at most, oldest first
    missed_in_a_row: int                    # his team's games (0: he played its last one)
    not_yet_played: bool                    # projected, and yet to play this season

    @classmethod
    def from_answer(cls, data: Any) -> "PlayerRead":
        team, last = data["team"], data["last_minutes"]
        if not isinstance(last, list):
            raise TypeError("his last minutes are a list")
        read = cls(
            player_id=_whole(data["player_id"]),
            team=_team(team) if team is not None else None,
            games_played=_count(data["games_played"]),
            usual_minutes=_number(data["usual_minutes"]),
            last_minutes=tuple(_number(minutes) for minutes in last),
            missed_in_a_row=_count(data["missed_in_a_row"]),
            not_yet_played=_flag(data["not_yet_played"]),
        )
        if len(read.last_minutes) != min(read.games_played, RECENT_GAMES):
            raise ValueError("his last minutes are not those of his last games")
        return read


@dataclass(frozen=True)
class Regular:
    """One of a team's regulars: a player established at twenty minutes a game or more."""

    player_id: int
    usual_minutes: float
    missed_in_a_row: int
    not_yet_played: bool

    @classmethod
    def from_answer(cls, data: Any) -> "Regular":
        return cls(
            player_id=_whole(data["player_id"]),
            usual_minutes=_number(data["usual_minutes"]),
            missed_in_a_row=_count(data["missed_in_a_row"]),
            not_yet_played=_flag(data["not_yet_played"]),
        )

    def check(self, read: Optional[PlayerRead], team: str) -> None:
        """Raise unless this is one of the players read, on `team`, saying of him what his own
        record says. A read's packet takes the player himself from that record and his
        teammates from this one: with the two apart he would be playing in his own packet and
        out in a teammate's, his minutes freed for a note that outlives the morning."""
        if read is None:
            raise ValueError("a regular who is not among the players read")
        if read.team != team:
            raise ValueError("a regular of a team he is not read on")
        if (self.missed_in_a_row, self.not_yet_played) != (read.missed_in_a_row, read.not_yet_played):
            raise ValueError("a regular whose absence is not his own record's")
        if abs(self.usual_minutes - read.usual_minutes) > SAME_MINUTES:
            raise ValueError("a regular whose usual minutes are not his own record's")


@dataclass(frozen=True)
class Reading:
    """The season as the engine's model reads it on a morning, before any note: the same
    whichever builds were asked for."""

    # Every player the model holds, in its order: first appearance in the box scores, then the
    # projected players still waiting for a first game
    players: dict[int, PlayerRead]
    regulars: dict[str, tuple[Regular, ...]]    # each team's, the ones who played its last game first
    games_left: dict[str, int]                  # each team's, from the day on

    @classmethod
    def from_answer(cls, data: Any) -> "Reading":
        """Read strictly: anything missing or mistyped raises, and so does a reading that
        contradicts itself. A player is read once. A regular is one team's, once, and agrees
        with the same player's own record (`Regular.check`): listed twice, his absence would
        free his minutes twice."""
        sent, regulars, left = data["players"], data["regulars"], data["games_left"]
        if not isinstance(sent, list) or not isinstance(regulars, dict) or not isinstance(left, dict):
            raise TypeError("a reading is its players, each team's regulars and its games left")
        players: dict[int, PlayerRead] = {}
        for one in sent:
            read = PlayerRead.from_answer(one)
            if read.player_id in players:
                raise ValueError("a player read twice")
            players[read.player_id] = read
        teams: dict[str, tuple[Regular, ...]] = {}
        listed: set[int] = set()
        for team, members in regulars.items():
            if not isinstance(members, list):
                raise TypeError("a team's regulars are a list")
            team = _team(team)
            teams[team] = tuple(Regular.from_answer(member) for member in members)
            for member in teams[team]:
                if member.player_id in listed:
                    raise ValueError("a regular listed twice")
                listed.add(member.player_id)
                member.check(players.get(member.player_id), team)
        return cls(players=players, regulars=teams,
                   games_left={_team(team): _count(games) for team, games in left.items()})


@dataclass(frozen=True)
class BuiltMorning:
    """The engine's answer for one morning, or why there is none."""

    available: bool
    reason: Optional[str] = None
    season: str = ""
    as_of: Optional[date] = None
    version: str = ""                       # every row's raw.version: the coefficients and the status table
    coefficients: str = ""
    # What the engine read, whichever notes a build was asked with
    lines: int = 0
    newest_line: Optional[date] = None
    projected: int = 0                      # players with a preseason projection
    prior: Optional[str] = None             # the source it came from
    statuses: int = 0
    status_table: Optional[int] = None
    builds: dict[str, Build] = field(default_factory=dict)
    # The season as the model reads it, when it was asked for
    reading: Optional[Reading] = None

    @classmethod
    def unavailable(cls, reason: str) -> "BuiltMorning":
        return cls(available=False, reason=reason)

    @classmethod
    def from_answer(cls, data: Any, season: str, as_of: date, kinds: Sequence[str],
                    reading: bool = False) -> "BuiltMorning":
        """Build from the service's answer; anything malformed, or not the morning and the
        builds asked for, is unavailable. So is a build with no rows: a morning that is asked
        for always projects someone, and whoever stores an empty one empties the day. With
        `reading` the answer must carry the season as the model reads it, every projected
        player of every build in it: a screen made from part of a league would pass over the
        rest without a word. And a player a build expects to play is on a team the reading
        gives a game: a packet would say he plays games his team does not have."""
        try:
            if data["season"] != season or date.fromisoformat(data["as_of"]) != as_of:
                return cls.unavailable("features_wrong_morning")
            read = data["read"]
            newest = read.get("newest_line")
            table = read.get("status_table")
            builds = {kind: Build.from_answer(data["builds"][kind], season, as_of) for kind in kinds}
            if any(not build.rows for build in builds.values()):
                return cls.unavailable("features_empty_build")
            season_read = Reading.from_answer(data["reading"]) if reading else None
            if season_read is not None:
                for build in builds.values():
                    for row in build.rows:
                        player = season_read.players.get(row["player"])
                        if player is None:
                            raise ValueError("a projected player the reading leaves out")
                        if row["raw"]["games"] > 0 and not season_read.games_left.get(player.team or "", 0):
                            raise ValueError("a player expected to play for a team with no game left")
            return cls(
                available=True,
                season=season,
                as_of=as_of,
                version=str(data["version"]),
                coefficients=str(data["coefficients"]),
                lines=_whole(read["lines"]),
                newest_line=date.fromisoformat(newest) if newest else None,
                projected=_whole(read["projected"]),
                prior=read.get("prior"),
                statuses=_whole(read["statuses"]),
                status_table=_whole(table) if table is not None else None,
                builds=builds,
                reading=season_read,
            )
        except _MALFORMED:
            return cls.unavailable("features_malformed_response")


@dataclass(frozen=True)
class Side:
    """One side of a preview: his line in a game he plays (the stat keys and `min`), the games he
    is expected to play from the day on, and the runs of alike games the two are averaged over
    (first day, last day, games, chance, minutes, usage)."""

    line: dict[str, float]
    games: float
    timeline: tuple[tuple, ...]

    @classmethod
    def from_answer(cls, data: Any) -> "Side":
        return cls(
            line={key: _number(data["line"][key]) for key in PlayerProjection.STAT_KEYS},
            games=_number(data["games"]),
            timeline=_runs(data["timeline"]),
        )


@dataclass(frozen=True)
class NoteStands:
    """How a tried note stands on the morning."""

    state: str                              # in_force | review_due | ended
    games: bool
    role: bool
    reasons: tuple[str, ...] = ()


@dataclass(frozen=True)
class TriedNote:
    """The engine's answer for one player under a note, or why there is none. `before` and
    `after` are None when the model does not project him."""

    available: bool
    reason: Optional[str] = None
    player_id: int = 0
    as_of: Optional[date] = None
    before: Optional[Side] = None
    after: Optional[Side] = None
    standing: Optional[NoteStands] = None

    @classmethod
    def unavailable(cls, reason: str) -> "TriedNote":
        return cls(available=False, reason=reason)

    @classmethod
    def from_answer(cls, data: Any, player_id: int, as_of: date) -> "TriedNote":
        try:
            if _whole(data["player_id"]) != player_id or date.fromisoformat(data["as_of"]) != as_of:
                return cls.unavailable("features_wrong_morning")
            before, after, found = data["before"], data["after"], data.get("standing")
            if (before is None) != (after is None):
                return cls.unavailable("features_malformed_response")
            return cls(
                available=True,
                player_id=player_id,
                as_of=as_of,
                before=Side.from_answer(before) if before is not None else None,
                after=Side.from_answer(after) if after is not None else None,
                standing=NoteStands(
                    state=str(found["state"]), games=bool(found["games"]), role=bool(found["role"]),
                    reasons=tuple(str(reason) for reason in found["reasons"]),
                ) if found is not None else None,
            )
        except _MALFORMED:
            return cls.unavailable("features_malformed_response")


def preseason_request(
    target: int,
    coeffs: Coefficients,
    history: Mapping[int, Sequence[HistoryRow]],
    espn: Mapping[int, EspnLine],
    adjustments: Mapping[int, Adjustment],
    roster: Iterable[int],
) -> dict:
    """The preseason question as `preseason` sends it: every fact the model reads. History goes
    in the order it was read (players as they come, each one's seasons as they come): a role
    cell's seasons are added up in it, and the same order gives the same sum."""
    return {
        "target": int(target),
        "coefficients": {
            "version": coeffs.version,
            "curve": {bucket: dict(step) for bucket, step in coeffs.curve.items()},
            "gp_beta": list(coeffs.gp_beta),
            "weights": list(coeffs.weights),
            "reg_minutes": coeffs.reg_minutes,
            "reg_games": coeffs.reg_games,
            "gp_mean": coeffs.gp_mean,
            "gp_shrink": coeffs.gp_shrink,
            "espn_weight": coeffs.espn_weight,
            "rookie_gp_mean": coeffs.rookie_gp_mean,
        },
        "history": [
            {
                "player_id": player_id, "season": row.season, "gp": row.gp, "minutes": row.minutes,
                "totals": dict(row.totals), "age": row.age, "from_year": row.from_year,
            }
            for player_id, rows in history.items() for row in rows
        ],
        "espn": [
            {"player_id": player_id, "per_game": dict(line.per_game), "minutes": line.minutes, "games": line.games}
            for player_id, line in espn.items()
        ],
        "adjustments": [
            {
                "player_id": player_id, "id": adjustment.id, "minutes": adjustment.minutes,
                "games": adjustment.games, "games_available": adjustment.games_available,
                "usage": adjustment.usage, "rates": dict(adjustment.rates or {}),
            }
            for player_id, adjustment in adjustments.items()
        ],
        "roster": sorted(set(roster)),
    }


def _stage(data: Any, player_id: int, components: dict) -> Projection:
    """One stage of a player's answer: the line of a veteran holds every rate, the line of a
    player ESPN alone projects holds the twelve stats ESPN gives. Anything else raises."""
    per_game = data["per_game"]
    if not isinstance(per_game, dict):
        raise TypeError("a line is its stats by name")
    keys = {len(RATE_KEYS): RATE_KEYS, len(LINE_KEYS): LINE_KEYS}.get(len(per_game))
    if keys is None or set(per_game) != set(keys):
        raise ValueError("not the stats of a line")
    return Projection(
        player_id=player_id,
        minutes=_number(data["minutes"]),
        games=_number(data["games"]),
        per_game={key: _number(per_game[key]) for key in keys},
        dd_rate=_number(data["dd_rate"]),
        td_rate=_number(data["td_rate"]),
        components=components,
    )


def _breakdown(data: Any, espn: Mapping[int, EspnLine], version: str) -> Breakdown:
    """One player of the answer as the model's own breakdown: his three stages, and on the
    final one what it was built from (`components`, which the stored row and the page read)."""
    player_id = _whole(data["player_id"])
    age, seasons, weight, adjustment = data["age"], data["seasons"], data["espn_weight"], data["adjustment_id"]
    built_from = {
        "age": _number(age) if age is not None else None,
        "seasons": [_whole(season) for season in seasons] if seasons is not None else None,
    }
    blended = built_from | {"espn_weight": _number(weight) if weight is not None else None}
    final = blended | {"adjustment_id": _whole(adjustment) if adjustment is not None else None, "version": version}
    statistical = data["statistical"]
    return Breakdown(
        player_id=player_id,
        statistical=_stage(statistical, player_id, dict(built_from)) if statistical is not None else None,
        espn=espn.get(player_id),
        blended=_stage(data["blended"], player_id, blended),
        final=_stage(data["final"], player_id, final),
    )


@dataclass(frozen=True)
class BuiltPreseason:
    """The engine's answer for the season ahead, or why there is none: every projected player's
    stages, by player id."""

    available: bool
    reason: Optional[str] = None
    version: str = ""
    breakdowns: tuple[Breakdown, ...] = ()
    skipped: tuple[int, ...] = ()               # rostered, with nothing to project them from

    @property
    def projections(self) -> list[Projection]:
        """The published line of every projected player: what cv-projection stores."""
        return [breakdown.final for breakdown in self.breakdowns]

    @classmethod
    def unavailable(cls, reason: str) -> "BuiltPreseason":
        return cls(available=False, reason=reason)

    @classmethod
    def from_answer(cls, data: Any, request: dict, espn: Mapping[int, EspnLine]) -> "BuiltPreseason":
        """Build from the service's answer to `request`. Anything malformed is unavailable; so
        is an answer for another season or other coefficients, and one that does not name every
        rostered player exactly once, projected or skipped: part of a league is not a league."""
        try:
            version = request["coefficients"]["version"]
            if _whole(data["target"]) != request["target"] or data["version"] != version:
                return cls.unavailable("features_wrong_season")
            breakdowns = tuple(_breakdown(player, espn, version) for player in data["players"])
            skipped = tuple(_whole(player_id) for player_id in data["skipped"])
            projected = [breakdown.player_id for breakdown in breakdowns]
            if projected != sorted(set(projected)) or sorted([*projected, *skipped]) != request["roster"]:
                return cls.unavailable("features_partial_answer")
            return cls(available=True, version=version, breakdowns=breakdowns, skipped=skipped)
        except _MALFORMED:
            return cls.unavailable("features_malformed_response")


@dataclass(frozen=True)
class ScoredNight:
    """One night scored on one morning's rows, as nba.model_scores stores it, or why there is none."""

    available: bool
    reason: Optional[str] = None
    versions: tuple[str, ...] = ()              # what the rows were built with
    players: int = 0
    played: int = 0
    score: dict = field(default_factory=dict)   # sums (services.model_scores.Score)
    nights: tuple[dict, ...] = ()               # every player sent, in the order sent

    @classmethod
    def unavailable(cls, reason: str) -> "ScoredNight":
        return cls(available=False, reason=reason)

    @classmethod
    def from_answer(cls, data: Any, request: dict) -> "ScoredNight":
        """Build from the service's answer to `request`. Anything malformed is unavailable; so is
        an answer for another night or morning, and one that is not about every player sent."""
        try:
            if data["as_of"] != request["as_of"] or data["game_date"] != request["game_date"]:
                return cls.unavailable("features_wrong_night")
            nights = tuple(_scored_player(player) for player in data["nights"])
            played = sum(1 for player in nights if player["had_points"] is not None)
            score = Score.of(data["score"])
            if ([player["player_id"] for player in nights] != [player["player_id"] for player in request["players"]]
                    or _whole(data["players"]) != len(nights) or _whole(data["played"]) != played
                    or score.chance.n != len(nights) or score.points.n != played):
                return cls.unavailable("features_partial_answer")
            versions = data["versions"]
            if not (isinstance(versions, list) and versions and all(v and isinstance(v, str) for v in versions)):
                return cls.unavailable("features_malformed_response")
            return cls(available=True, versions=tuple(versions), players=len(nights), played=played, score=data["score"],
                       nights=nights)
        except _MALFORMED:
            return cls.unavailable("features_malformed_response")


def _scored_player(player: Any) -> dict:
    """One player's night: what was said of him, and what he had (both nulls when he sat)."""
    had = (player["had_minutes"], player["had_points"])
    if (had[0] is None) != (had[1] is None):
        raise ValueError("half a box score")
    return {
        "player_id": _whole(player["player_id"]),
        **{key: _number(player[key]) for key in ("chance", "minutes", "points")},
        "had_minutes": None if had[0] is None else _number(had[0]),
        "had_points": None if had[1] is None else _number(had[1]),
    }


@dataclass(frozen=True)
class Price:
    """What the engine says now of one player's game on a night: the chance he plays, and his
    minutes and line if he does."""

    player_id: int
    team: str
    chance: float
    minutes: float
    line: dict[str, float]


@dataclass(frozen=True)
class PricedNight:
    """The engine's prices of a night as they stand, or why there are none. A player it does not
    project, or whose team it holds no game for that night, has no price."""

    available: bool
    reason: Optional[str] = None
    state: int = 0                              # the version of the state it answered from
    prices: tuple[Price, ...] = ()

    @classmethod
    def unavailable(cls, reason: str) -> "PricedNight":
        return cls(available=False, reason=reason)

    @classmethod
    def from_answer(cls, data: Any, request: dict) -> "PricedNight":
        """Build from the service's answer to `request`. Anything malformed is unavailable, and so
        is an answer that is not about every player asked for, in the order asked."""
        try:
            if [player["player_id"] for player in data["players"]] != request["players"]:
                return cls.unavailable("features_partial_answer")
            prices = tuple(
                Price(
                    player_id=_whole(player["player_id"]), team=str(player["team"]),
                    chance=_number(night["chance"]), minutes=_number(night["minutes"]),
                    line={key: _number(night["line"][key]) for key in LINE_KEYS},
                )
                for player in data["players"] for night in player["nights"] if night["date"] == request["start"]
            )
            return cls(available=True, state=_whole(data["state"]["version"]), prices=prices)
        except _MALFORMED:
            return cls.unavailable("features_malformed_response")


class EngineClient:
    """Asks the features service's engine to build a morning. Disabled when it isn't configured."""

    def __init__(self, features_url: Optional[str], features_token: Optional[str]):
        self._features_url = (features_url or "").strip().rstrip("/")
        self._features_token = features_token or ""
        self._log = get_logger("engine_client")

    @property
    def enabled(self) -> bool:
        """Whether the features service can be asked: its address and the shared token are set."""
        return bool(self._features_url and self._features_token)

    def _post(self, path: str, body: dict, timeout: float,
              correlation_id: Optional[str]) -> tuple[Optional[dict], Optional[str], Optional[int], Optional[str]]:
        """POST to the features service: (answer, why there is none, status, an error excerpt)."""
        return post_features(self._features_url, self._features_token, path, body, timeout, correlation_id)

    def morning(self, season: str, as_of: date, kinds: Sequence[str] = (HAND,),
                correlation_id: Optional[str] = None, *, reading: bool = False) -> BuiltMorning:
        """Every player's row for the morning of `as_of`, built from what the tables hold now,
        once for each of `kinds` (`HAND`, `ANALYST`). With `reading`, also the season as the
        model reads it (`BuiltMorning.reading`)."""
        kinds = list(kinds)
        if not kinds or len(set(kinds)) != len(kinds) or any(kind not in KINDS for kind in kinds):
            raise ValueError(f"kinds names no build, or one twice, or one that is not {KINDS}: {kinds}")
        if not self.enabled:
            return BuiltMorning.unavailable("features_not_configured")
        started = time.monotonic()
        answer, reason, status_code, error = None, None, None, None
        try:
            body = {"season": season, "as_of": as_of.isoformat(), "notes": kinds}
            if reading:
                # only when wanted: a morning asked without it is asked as it always was
                body["reading"] = True
            answer, reason, status_code, error = self._post(MORNING_PATH, body, MORNING_READ_TIMEOUT_SECONDS,
                                                            correlation_id)
        except Exception as exc:  # a client bug fails the run with a reason, not a traceback
            # by its type alone: what a library says of a request it refused can quote the header
            reason, error = f"features_{type(exc).__name__}", None
        built = (BuiltMorning.from_answer(answer, season, as_of, kinds, reading) if answer is not None
                 else BuiltMorning.unavailable(reason or "features_unavailable"))
        log = self._log.info if built.available else self._log.warning
        log(
            "engine_morning",
            season=season,
            as_of=as_of.isoformat(),
            notes=kinds,
            available=built.available,
            reason=built.reason,
            players={kind: len(build.rows) for kind, build in built.builds.items()},
            reading=len(built.reading.players) if built.reading is not None else None,
            version=built.version or None,
            status_code=status_code,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            read_ms=answer.get("read_ms") if answer else None,
            build_ms=answer.get("build_ms") if answer else None,
            error=error,
        )
        return built

    def tried(self, season: str, as_of: date, player_id: int, note: Optional[dict], *,
              analyst_notes: bool, correlation_id: Optional[str] = None) -> TriedNote:
        """One player as he stands on the morning of `as_of` and as `note` would leave him
        (None: with no note at all). `note` is the engine's own shape (`note_request`).
        `analyst_notes` says whether "as he stands" reads the analyst's notes under the ones
        written by hand, as the projection everybody is shown does once the analyst is live."""
        if not self.enabled:
            return TriedNote.unavailable("features_not_configured")
        started = time.monotonic()
        answer, reason, status_code, error = None, None, None, None
        try:
            body = {"season": season, "as_of": as_of.isoformat(), "analyst_notes": bool(analyst_notes),
                    "player_id": int(player_id), "note": note}
            answer, reason, status_code, error = self._post(TRY_PATH, body, TRY_READ_TIMEOUT_SECONDS, correlation_id)
        except Exception as exc:  # a client bug costs the page its preview, not the page
            reason, error = f"features_{type(exc).__name__}", None
        tried = (TriedNote.from_answer(answer, int(player_id), as_of) if answer is not None
                 else TriedNote.unavailable(reason or "features_unavailable"))
        log = self._log.info if tried.available else self._log.warning
        log(
            "engine_note_tried",
            as_of=as_of.isoformat(),
            player_id=player_id,
            note=note is not None,
            analyst_notes=bool(analyst_notes),
            available=tried.available,
            reason=tried.reason,
            projected=tried.before is not None,
            status_code=status_code,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            read_ms=answer.get("read_ms") if answer else None,
            build_ms=answer.get("build_ms") if answer else None,
            error=error,
        )
        return tried

    def scored(self, as_of: date, game_date: date, weights: Mapping[str, float], players: Sequence[dict],
               correlation_id: Optional[str] = None) -> ScoredNight:
        """How the rows stored on the morning of `as_of` did on the night of `game_date`. `players`
        is every player whose team played, each in the engine's own shape: his stored `line` and
        `raw`, his `age`, his `average` so far, and what he `had` (None: he sat)."""
        if not self.enabled:
            return ScoredNight.unavailable("features_not_configured")
        started = time.monotonic()
        answer, reason, status_code, error = None, None, None, None
        request = {"as_of": as_of.isoformat(), "game_date": game_date.isoformat(), "weights": dict(weights),
                   "players": list(players)}
        try:
            answer, reason, status_code, error = self._post(SCORE_PATH, request, SCORE_READ_TIMEOUT_SECONDS,
                                                            correlation_id)
        except Exception as exc:  # a client bug fails the run with a reason, not a traceback
            reason, error = f"features_{type(exc).__name__}", None
        scored = (ScoredNight.from_answer(answer, request) if answer is not None
                  else ScoredNight.unavailable(reason or "features_unavailable"))
        log = self._log.info if scored.available else self._log.warning
        log(
            "engine_night_scored",
            as_of=as_of.isoformat(),
            game_date=game_date.isoformat(),
            players=len(players),
            played=scored.played,
            available=scored.available,
            reason=scored.reason,
            status_code=status_code,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            error=error,
        )
        return scored

    def night(self, day: date, players: Sequence[int], correlation_id: Optional[str] = None) -> PricedNight:
        """What the engine says now of these players' games on `day`, from the state it holds:
        nothing is read or built for it."""
        if not self.enabled:
            return PricedNight.unavailable("features_not_configured")
        started = time.monotonic()
        answer, reason, status_code, error = None, None, None, None
        request = {"players": list(players), "start": day.isoformat(), "end": day.isoformat()}
        try:
            answer, reason, status_code, error = self._post(LINES_PATH, request, LINES_READ_TIMEOUT_SECONDS,
                                                            correlation_id)
        except Exception as exc:  # a client bug fails the call with a reason, not a traceback
            reason, error = f"features_{type(exc).__name__}", None
        priced = (PricedNight.from_answer(answer, request) if answer is not None
                  else PricedNight.unavailable(reason or "features_unavailable"))
        log = self._log.info if priced.available else self._log.warning
        log(
            "engine_night_priced",
            day=day.isoformat(),
            asked=len(players),
            priced=len(priced.prices),
            state=priced.state or None,
            available=priced.available,
            reason=priced.reason,
            status_code=status_code,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            error=error,
        )
        return priced

    def preseason(
        self,
        target: int,
        coeffs: Coefficients,
        history: Mapping[int, Sequence[HistoryRow]],
        espn: Mapping[int, EspnLine],
        adjustments: Mapping[int, Adjustment],
        roster: Iterable[int],
        correlation_id: Optional[str] = None,
    ) -> BuiltPreseason:
        """Every rostered player's projection for the season starting `target`, at each stage,
        from the facts given: what the Python model's `project_breakdown` worked out here
        until step 6b. With nobody rostered there is nothing to ask."""
        roster = sorted(set(roster))
        if not roster:
            return BuiltPreseason(available=True, version=coeffs.version)
        if not self.enabled:
            return BuiltPreseason.unavailable("features_not_configured")
        started = time.monotonic()
        request, answer, reason, status_code, error = None, None, None, None, None
        try:
            request = preseason_request(target, coeffs, history, espn, adjustments, roster)
            answer, reason, status_code, error = self._post(PRESEASON_PATH, request, PRESEASON_READ_TIMEOUT_SECONDS,
                                                            correlation_id)
        except Exception as exc:  # a client bug fails the run with a reason, not a traceback
            reason, error = f"features_{type(exc).__name__}", None
        built = (BuiltPreseason.from_answer(answer, request, espn) if answer is not None
                 else BuiltPreseason.unavailable(reason or "features_unavailable"))
        log = self._log.info if built.available else self._log.warning
        log(
            "engine_preseason",
            target=target,
            coefficients=coeffs.version,
            roster=len(roster),
            history=sum(len(rows) for rows in history.values()),
            espn=len(espn),
            adjustments=len(adjustments),
            available=built.available,
            reason=built.reason,
            players=len(built.breakdowns),
            skipped=len(built.skipped),
            status_code=status_code,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            build_ms=answer.get("ms") if isinstance(answer, dict) else None,
            error=error,
        )
        return built


def note_request(
    *,
    written: datetime,
    review_date: date,
    minutes: Optional[float] = None,
    usage: Optional[float] = None,
    out_for_season: bool = False,
    return_date: Optional[date] = None,
    until_date: Optional[date] = None,
    depends_on: Optional[int] = None,
) -> dict:
    """A season note as `tried` sends it: what it states, when it would be saved (`written`,
    Eastern wall-clock time) and when it is due to be read again."""
    return {
        "written": written.replace(tzinfo=None).isoformat(),
        "review_date": review_date.isoformat(),
        "minutes": minutes,
        "usage": usage,
        "out_for_season": bool(out_for_season),
        "return_date": return_date.isoformat() if return_date else None,
        "until_date": until_date.isoformat() if until_date else None,
        "depends_on": depends_on,
    }


def engine_client_from_settings(settings: Any = default_settings) -> EngineClient:
    """The client the pipelines and the editor use: FEATURES_SERVER_ENDPOINT + FEATURES_TOKEN."""
    features_token = getattr(settings, "features_token", None)
    return EngineClient(
        features_url=getattr(settings, "features_server_endpoint", None),
        features_token=features_token.get_secret_value() if features_token else None,
    )
