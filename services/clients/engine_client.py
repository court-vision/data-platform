"""
Engine client: the questions this platform asks the pricing engine, which
lives in the features service. What each takes and answers is in the contract
(`typestry.features`: `MORNING`, `MORNING_TRY`, `NOTES_STANDING`, `STATUS_FIT`,
`MORNING_SCORE`, `LINES`, `PRESEASON`, `EXPERIMENTS`, `REFIT`), and they are asked through
`services.clients.features_client`.

Every projection is the engine's, and this repository has no model of its own.
This platform decides when a morning may be built (pipelines/live_projection.py:
the wait for last night, the day's refit) and writes the rows; the engine reads
the tables itself, as it does for its own state, and works every number out.

- `morning` asks for every player's row for one day, as nba.player_projections
  stores it, on the notes written by hand (`HAND`), with the analyst's under
  them (`ANALYST`), or both from the one read. The morning pipeline stores one
  build under `cv_live`; the analyst stores the pair. Asked with `reading`, the
  answer also carries the season as the engine's model reads it (`Reading`:
  what each player usually plays, how many of his team's games he has missed
  in a row, each team's regulars, the games it has left): what the analyst's
  screen and its reads' packets are made from.
- `tried` asks for one player as he stands and as a note would leave him: the
  projections editor's preview.
- `standings` asks which parts of some stored notes still hold on a morning
  (the editor's page, its history, the analyst and its digest).
- `status_fit` asks for the chance behind each injury status, fitted on what
  players with one went on to do (services.facts.status_refit sends and stores it).
- `scored` asks how a morning's stored rows did on a night since (the
  model-score pipeline). Like the preseason it reads nothing: this platform
  sends the rows, the box scores and what a stat is worth in points, and gets
  back sums (services.facts.model_scores reads them).
- `night` asks what the engine says now of some players' games on one day.
- `experiments` asks what has been tried on the model: the ideas and every
  run of one on past seasons, which the engine's build carries (the
  dashboard's Ideas page).
- `refit` asks for the model's numbers fitted again on past seasons, which the
  engine reads from the tables itself (the model-refit pipeline stores them).
- `trial` asks how one of those did beside the numbers in force on the nights
  since it was made (the model-trial pipeline).
- `preseason` asks for the projection of the season ahead. Unlike a
  morning the engine reads nothing for it: this platform sends what it read
  (services.facts.projection_inputs: three seasons of history, ESPN's line, the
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

What an answer carries is stored as the day's projection in place of the one
before. That each field is there and is what it should be is the contract's
(`Route.read`). What it can't say is checked here, and makes the whole answer
unavailable too: a row of another morning, a build with no rows at all, or a
reading that names a player twice, contradicts itself or leaves out a player a
build projects. Every caller would replace a stored day with what a build
holds, so a build that projects nobody is never handed to one. A preseason
answer names every rostered player once, projected or not, so one that is only
part of the league is told apart and never stored.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any, Iterable, Mapping, Optional, Sequence

from typestry import features

from core.settings import settings as default_settings
from services.clients.features_client import NOT_CONFIGURED, FeaturesClient, NoAnswer, Outcome, malformed
from services.facts.projection_shapes import (
    LINE_KEYS,
    RATE_KEYS,
    Adjustment,
    Breakdown,
    Coefficients,
    EspnLine,
    HistoryRow,
    Projection,
)

# Whose notes a build reads
HAND: features.NotesRead = "hand"
ANALYST: features.NotesRead = "analyst"
# What a whole line holds as a list, in order: fantasy points, minutes, the stats. The engine says it with
# every answer, and nba.night_lines holds its lists as they come
FIGURES = ("points", "min", *LINE_KEYS)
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
# One read of when a few players last played; a person may be waiting on the page
STANDINGS_READ_TIMEOUT_SECONDS = 10.0
# Two months of samples: a tenth of a second of the engine's work
STATUS_FIT_READ_TIMEOUT_SECONDS = 30.0
# A night takes the engine a few milliseconds; the background run that asks can wait
SCORE_READ_TIMEOUT_SECONDS = 20.0
# With the steps of its lines the morning is built seven times over, from a whole season's tables when its
# inputs were not saved
STEPS_READ_TIMEOUT_SECONDS = 60.0
# The engine works a league out in a few milliseconds; a person is waiting on the editor's page
PRESEASON_READ_TIMEOUT_SECONDS = 20.0
# One night of a few hundred players, from a state already built
LINES_READ_TIMEOUT_SECONDS = 10.0
# A list the engine's build carries, and a person is waiting on the page
EXPERIMENTS_READ_TIMEOUT_SECONDS = 10.0
# Eight seasons take the engine two minutes on four CPUs
REFIT_READ_TIMEOUT_SECONDS = 900.0
# A week of saved mornings, each priced twice: a few seconds, most of them reads
TRIAL_READ_TIMEOUT_SECONDS = 120.0


def stored_rows(build: features.MorningBuild, source: str, run_id) -> list[dict[str, Any]]:
    """A build's rows as `pipelines.live_projection.store` writes them under `source`: the
    columns of nba.player_projections, the day as a date."""
    return [
        {**row, "as_of_date": date.fromisoformat(row["as_of_date"]), "source": source, "pipeline_run_id": run_id}
        for row in build["rows"]
    ]


@dataclass(frozen=True)
class Reading:
    """The season as the engine's model reads it on a morning, before any note: the same
    whichever builds were asked for."""

    # Every player the model holds, in its order: first appearance in the box scores, then the
    # projected players still waiting for a first game
    players: dict[int, features.PlayerRead]
    regulars: dict[str, list[features.TeamRegular]]     # each team's, the ones who played its last game first
    games_left: dict[str, int]                          # each team's, from the day on

    @classmethod
    def from_answer(cls, reading: features.MorningReading) -> "Reading":
        """Refuses a reading that contradicts itself. A player is read once. A regular is one
        team's, once, and agrees with the same player's own record (`_same_record`): listed
        twice, his absence would free his minutes twice."""
        players: dict[int, features.PlayerRead] = {}
        for read in reading["players"]:
            if read["player_id"] in players:
                raise malformed("a player read twice")
            if len(read["last_minutes"]) != min(read["games_played"], RECENT_GAMES):
                raise malformed("his last minutes are not those of his last games")
            if read["missed_in_a_row"] < 0:     # the contract has any whole number here
                raise malformed("he missed fewer games than none")
            players[read["player_id"]] = read
        listed: set[int] = set()
        for team, members in reading["regulars"].items():
            for member in members:
                if member["player_id"] in listed:
                    raise malformed("a regular listed twice")
                listed.add(member["player_id"])
                _same_record(member, players.get(member["player_id"]), team)
        return cls(players=players, regulars=reading["regulars"], games_left=reading["games_left"])

    def covers(self, build: features.MorningBuild) -> None:
        """Refuses a build with a player this reading leaves out (a screen made from part of a
        league would pass over the rest without a word), or one expected to play for a team it
        gives no game (a packet would say he plays games his team does not have)."""
        for row in build["rows"]:
            player = self.players.get(row["player"])
            if player is None:
                raise malformed("a projected player the reading leaves out")
            if row["raw"]["games"] > 0 and not self.games_left.get(player["team"] or "", 0):
                raise malformed("a player expected to play for a team with no game left")


def _same_record(regular: features.TeamRegular, read: Optional[features.PlayerRead], team: str) -> None:
    """Refuses a regular who is not one of the players read, on `team`, with what his own record
    says of him. A read's packet takes the player himself from that record and his teammates
    from this one: with the two apart he would be playing in his own packet and out in a
    teammate's, his minutes freed for a note that outlives the morning."""
    if read is None:
        raise malformed("a regular who is not among the players read")
    if read["team"] != team:
        raise malformed("a regular of a team he is not read on")
    if (regular["missed_in_a_row"], regular["not_yet_played"]) != (read["missed_in_a_row"], read["not_yet_played"]):
        raise malformed("a regular whose absence is not his own record's")
    if abs(regular["usual_minutes"] - read["usual_minutes"]) > SAME_MINUTES:
        raise malformed("a regular whose usual minutes are not his own record's")


@dataclass(frozen=True)
class BuiltMorning(Outcome):
    """The engine's answer for one morning."""

    version: str = ""                       # every row's raw.version: the coefficients and the status table
    coefficients: str = ""
    # What the engine read, whichever notes a build was asked with
    read: Optional[features.MorningRead] = None
    builds: dict[str, features.MorningBuild] = field(default_factory=dict)
    # The season as the model reads it, when it was asked for
    reading: Optional[Reading] = None
    # Everything the builds read, when it was asked for: the engine's own document, stored whole
    # (nba.morning_inputs) and never read here
    inputs: Optional[dict[str, Any]] = None

    @classmethod
    def from_answer(cls, answer: features.MorningAnswer, season: str, as_of: date,
                    kinds: Sequence[features.NotesRead], reading: bool = False,
                    inputs: bool = False) -> "BuiltMorning":
        """Refuses an answer that is not the morning and the builds asked for, and a build with
        no rows: a morning that is asked for always projects someone, and whoever stores an
        empty one empties the day. With `reading` the answer must carry the season as the model
        reads it, every projected player of every build in it, and with `inputs` what it read."""
        day = as_of.isoformat()
        if (answer["season"], answer["as_of"]) != (season, day):
            raise NoAnswer("features_wrong_morning")
        builds: dict[str, features.MorningBuild] = {}
        for kind in kinds:
            build = answer["builds"].get(kind)
            if build is None:
                raise malformed(f"the {kind} build was not sent")
            if any((row["season"], row["as_of_date"], row["source"]) != (season, day, SOURCE) for row in build["rows"]):
                raise malformed("a row of another morning")
            builds[kind] = build
        if any(not build["rows"] for build in builds.values()):
            raise NoAnswer("features_empty_build")
        season_read = None
        if reading:
            sent = answer.get("reading")
            if sent is None:
                raise malformed("the reading was not sent")
            season_read = Reading.from_answer(sent)
            for build in builds.values():
                season_read.covers(build)
        saved = answer.get("inputs") if inputs else None
        if inputs and not (isinstance(saved, dict) and saved):
            raise malformed("what the morning was built from was not sent")
        return cls(available=True, version=answer["version"], coefficients=answer["coefficients"], read=answer["read"],
                   builds=builds, reading=season_read, inputs=saved)


@dataclass(frozen=True)
class TriedNote(Outcome):
    """The engine's answer for one player under a note. `before` and `after` are None when the
    model does not project him."""

    player_id: int = 0
    as_of: Optional[date] = None
    before: Optional[features.PreviewSide] = None
    after: Optional[features.PreviewSide] = None
    standing: Optional[features.NoteStanding] = None

    @classmethod
    def from_answer(cls, answer: features.TryAnswer, player_id: int, as_of: date) -> "TriedNote":
        if (answer["player_id"], answer["as_of"]) != (player_id, as_of.isoformat()):
            raise NoAnswer("features_wrong_morning")
        if (answer["before"] is None) != (answer["after"] is None):
            raise malformed("one side of the preview without the other")
        return cls(available=True, player_id=player_id, as_of=as_of, before=answer["before"], after=answer["after"],
                   standing=answer["standing"])


@dataclass(frozen=True)
class Standings(Outcome):
    """How some stored notes stand on a morning, in the order they were asked about."""

    standings: tuple[features.NoteStanding, ...] = ()

    @classmethod
    def from_answer(cls, answer: features.StandingAnswer, as_of: date, asked: int) -> "Standings":
        if answer["as_of"] != as_of.isoformat():
            raise NoAnswer("features_wrong_morning")
        if len(answer["standings"]) != asked:
            raise NoAnswer("features_partial_answer")
        return cls(available=True, standings=tuple(answer["standings"]))


@dataclass(frozen=True)
class FittedStatuses(Outcome):
    """The chance behind each injury status, as the engine fitted it."""

    fit: Optional[features.StatusFit] = None

    @classmethod
    def from_answer(cls, answer: features.StatusFit, asked: int) -> "FittedStatuses":
        if sum(seen["players"] for by in answer["samples"].values() for seen in by.values()) != asked:
            raise NoAnswer("features_partial_answer")
        return cls(available=True, fit=answer)


def preseason_coefficients(coeffs: Coefficients) -> features.CoefficientsDoc:
    """What the engine's preseason projection reads of the fitted file."""
    return {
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
    }


def preseason_request(
    target: int,
    coeffs: Coefficients,
    history: Mapping[int, Sequence[HistoryRow]],
    espn: Mapping[int, EspnLine],
    adjustments: Mapping[int, Adjustment],
    roster: Iterable[int],
) -> features.PreseasonRequest:
    """The preseason question as `preseason` sends it: every fact the model reads. History goes
    in the order it was read (players as they come, each one's seasons as they come): a role
    cell's seasons are added up in it, and the same order gives the same sum."""
    return {
        "target": target,
        "coefficients": preseason_coefficients(coeffs),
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


def _stage(line: features.PreseasonLine, player_id: int, components: dict) -> Projection:
    """One stage of a player's answer. The contract has its stats by any name: the line of a
    veteran holds every rate, the line of a player ESPN alone projects the twelve ESPN gives."""
    keys = RATE_KEYS if len(line["per_game"]) == len(RATE_KEYS) else LINE_KEYS
    if set(line["per_game"]) != set(keys):
        raise malformed("not the stats of a line")
    return Projection(
        player_id=player_id, minutes=line["minutes"], games=line["games"],
        per_game={key: line["per_game"][key] for key in keys},
        dd_rate=line["dd_rate"], td_rate=line["td_rate"], components=components,
    )


def _breakdown(player: features.PreseasonPlayer, espn: Mapping[int, EspnLine], version: str) -> Breakdown:
    """One player of the answer as the model's own breakdown: his three stages, and on the
    final one what it was built from (`components`, which the stored row and the page read)."""
    player_id, statistical = player["player_id"], player["statistical"]
    built_from = {"age": player["age"], "seasons": player["seasons"]}
    blended = built_from | {"espn_weight": player["espn_weight"]}
    final = blended | {"adjustment_id": player["adjustment_id"], "version": version}
    return Breakdown(
        player_id=player_id,
        statistical=_stage(statistical, player_id, built_from) if statistical is not None else None,
        espn=espn.get(player_id),
        blended=_stage(player["blended"], player_id, blended),
        final=_stage(player["final"], player_id, final),
    )


@dataclass(frozen=True)
class BuiltPreseason(Outcome):
    """The engine's answer for the season ahead: every projected player's stages, by player id."""

    version: str = ""
    breakdowns: tuple[Breakdown, ...] = ()
    skipped: tuple[int, ...] = ()               # rostered, with nothing to project them from

    @property
    def projections(self) -> list[Projection]:
        """The published line of every projected player: what cv-projection stores."""
        return [breakdown.final for breakdown in self.breakdowns]

    @classmethod
    def from_answer(cls, answer: features.PreseasonAnswer, target: int, version: str, espn: Mapping[int, EspnLine],
                    roster: Sequence[int]) -> "BuiltPreseason":
        """Refuses an answer for another season or other coefficients, and one that does not name
        every player of `roster` (sorted) exactly once, projected or skipped: part of a league
        is not a league."""
        if (answer["target"], answer["version"]) != (target, version):
            raise NoAnswer("features_wrong_season")
        projected = [player["player_id"] for player in answer["players"]]
        if projected != sorted(set(projected)) or sorted([*projected, *answer["skipped"]]) != roster:
            raise NoAnswer("features_partial_answer")
        return cls(available=True, version=version, skipped=tuple(answer["skipped"]),
                   breakdowns=tuple(_breakdown(player, espn, version) for player in answer["players"]))


@dataclass(frozen=True)
class ScoredNight(Outcome):
    """One night scored on one morning's rows, as nba.model_scores stores it."""

    versions: tuple[str, ...] = ()                  # what the rows were built with
    players: int = 0
    played: int = 0
    score: Optional[features.NightScore] = None     # sums (services.facts.model_scores.Score)
    nights: tuple[features.ScoredNight, ...] = ()   # every player sent, in the order sent
    steps: Optional[features.NightSteps] = None     # the lines after each step of the model, summed
    no_steps: Optional[str] = None                  # why there are none, when they were asked for

    @classmethod
    def from_answer(cls, answer: features.ScoreAnswer, request: features.ScoreRequest) -> "ScoredNight":
        """Refuses an answer for another night or morning, one that is not about every player
        sent, and one whose sums or counts are over other players than it lists."""
        if (answer["as_of"], answer["game_date"]) != (request["as_of"], request["game_date"]):
            raise NoAnswer("features_wrong_night")
        nights, score = answer["nights"], answer["score"]
        if any((player["had_minutes"] is None) != (player["had_points"] is None) for player in nights):
            raise malformed("half a box score")
        if not answer["versions"]:
            raise malformed("rows built with nothing")
        played = sum(player["had_points"] is not None for player in nights)
        if ([player["player_id"] for player in nights] != [player["player_id"] for player in request["players"]]
                or (answer["players"], answer["played"]) != (len(nights), played)
                or (score["chance"]["n"], score["points"]["n"]) != (len(nights), played)):
            raise NoAnswer("features_partial_answer")
        steps = answer["steps"]
        after = len(steps["steps"]) if steps else 0
        if (tuple(answer["figures"]) != FIGURES
                or any(len(line) != len(FIGURES) for player in nights
                       for line in (player["line"], player["had"] or player["line"], *(player["steps"] or ())))
                or any(len(player["steps"]) != after for player in nights if player["steps"] is not None)
                or steps and not len(steps["said"]) == len(steps["squared"]) == after):
            raise malformed("lines of other figures or steps")
        return cls(available=True, versions=tuple(answer["versions"]), players=len(nights), played=played, score=score,
                   nights=tuple(nights), steps=steps, no_steps=answer["no_steps"])


@dataclass(frozen=True)
class Price:
    """What the engine says now of one player's game on a night: the chance he plays, and his
    minutes and line if he does."""

    player_id: int
    team: str
    chance: float
    minutes: float
    line: features.StatLine


@dataclass(frozen=True)
class PricedNight(Outcome):
    """The engine's prices of a night as they stand. A player it does not project, or whose team
    it holds no game for that night, has no price."""

    state: int = 0                              # the version of the state it answered from
    prices: tuple[Price, ...] = ()
    teamless: tuple[int, ...] = ()              # a game and no team: no price of his can be stored

    @classmethod
    def from_answer(cls, answer: features.LinesResponse, request: features.LinesRequest) -> "PricedNight":
        """Refuses an answer that is not about every player asked for, in the order asked. The one
        who has a game and no team is passed over alone: the engine keeps few states, so the
        others' prices could not be asked for again."""
        if [player["player_id"] for player in answer["players"]] != request["players"]:
            raise NoAnswer("features_partial_answer")
        prices, teamless = [], []
        for player in answer["players"]:
            for night in player["nights"]:
                if night["date"] != request["start"]:
                    continue
                # the contract has both optional: a line goes with a question without weights, a team with a game
                team, line = player["team"], night.get("line")
                if line is None:
                    raise malformed("a game with no line")
                if team is None:
                    teamless.append(player["player_id"])
                    continue
                prices.append(Price(player["player_id"], team, night["chance"], night["minutes"], line))
        return cls(available=True, state=answer["state"]["version"], prices=tuple(prices), teamless=tuple(teamless))


@dataclass(frozen=True)
class TriedIdeas(Outcome):
    """What has been tried on the model, as the engine's build has it: read whole, nothing to
    check beyond the contract."""

    model: str = ""                                         # the coefficients its build carries
    ideas: tuple[features.ListedIdea, ...] = ()
    earlier: tuple[features.EarlierIdea, ...] = ()          # measured before there was a scoreboard

    @classmethod
    def from_answer(cls, answer: features.ExperimentsAnswer) -> "TriedIdeas":
        return cls(available=True, model=answer["model"], ideas=tuple(answer["ideas"]), earlier=tuple(answer["earlier"]))


@dataclass(frozen=True)
class RefitModel(Outcome):
    """The model's numbers fitted again, as the engine answered it."""

    refit: Optional[features.Refit] = None

    @classmethod
    def from_answer(cls, answer: features.Refit) -> "RefitModel":
        if not isinstance(answer["weights"], dict) or not answer["weights"]:
            raise malformed("a refit without its coefficients")
        return cls(available=True, refit=answer)


@dataclass(frozen=True)
class RefitTrial(Outcome):
    """A refit beside the numbers in force on the nights since it was made, as the engine answered it."""

    trial: Optional[features.Trial] = None

    @classmethod
    def from_answer(cls, answer: features.Trial, nights: Sequence[date]) -> "RefitTrial":
        """Refuses one on nights that were not asked about."""
        if not set(answer["nights"]) <= {night.isoformat() for night in nights}:
            raise NoAnswer("features_wrong_night")
        return cls(available=True, trial=answer)


class EngineClient(FeaturesClient):
    """Asks the features service's engine to build a morning. Disabled when it isn't configured."""

    log_name = "engine_client"

    def morning(self, season: str, as_of: date, kinds: Sequence[features.NotesRead] = (HAND,),
                correlation_id: Optional[str] = None, *, reading: bool = False,
                inputs: bool = False) -> BuiltMorning:
        """Every player's row for the morning of `as_of`, built from what the tables hold now,
        once for each of `kinds` (`HAND`, `ANALYST`). With `reading`, also the season as the
        model reads it (`BuiltMorning.reading`); with `inputs`, everything the builds read, to
        store beside the rows (`BuiltMorning.inputs`)."""
        kinds = list(kinds)
        if not kinds or len(set(kinds)) != len(kinds):
            raise ValueError(f"kinds names no build, or one twice: {kinds}")
        if not self.enabled:
            return BuiltMorning.unavailable(NOT_CONFIGURED)
        body: features.MorningRequest = {"season": season, "as_of": as_of.isoformat(), "notes": kinds}
        if reading:
            # only when wanted: a morning asked without it is asked as it always was
            body["reading"] = True
        if inputs:
            body["inputs"] = True
        built, call = self._put(
            BuiltMorning, features.MORNING, lambda: body,
            lambda answer: BuiltMorning.from_answer(answer, season, as_of, kinds, reading, inputs),
            MORNING_READ_TIMEOUT_SECONDS, correlation_id,
        )
        self._tell(
            "engine_morning", built, call,
            season=season,
            as_of=as_of.isoformat(),
            notes=kinds,
            players={kind: len(build["rows"]) for kind, build in built.builds.items()},
            reading=len(built.reading.players) if built.reading is not None else None,
            version=built.version or None,
            read_ms=call.answer["read_ms"] if call.answer else None,
            build_ms=call.answer["build_ms"] if call.answer else None,
        )
        return built

    def tried(self, season: str, as_of: date, player_id: int, note: Optional[features.TriedNote], *,
              analyst_notes: bool, correlation_id: Optional[str] = None) -> TriedNote:
        """One player as he stands on the morning of `as_of` and as `note` would leave him
        (None: with no note at all). `analyst_notes` says whether "as he stands" reads the
        analyst's notes under the ones written by hand, as the projection everybody is shown
        does once the analyst is live."""
        if not self.enabled:
            return TriedNote.unavailable(NOT_CONFIGURED)
        body: features.TryRequest = {"season": season, "as_of": as_of.isoformat(), "analyst_notes": analyst_notes,
                                     "player_id": player_id, "note": note}
        tried, call = self._put(
            TriedNote, features.MORNING_TRY, lambda: body,
            lambda answer: TriedNote.from_answer(answer, player_id, as_of), TRY_READ_TIMEOUT_SECONDS, correlation_id,
        )
        self._tell(
            "engine_note_tried", tried, call,
            as_of=as_of.isoformat(),
            player_id=player_id,
            note=note is not None,
            analyst_notes=analyst_notes,
            projected=tried.before is not None,
            read_ms=call.answer["read_ms"] if call.answer else None,
            build_ms=call.answer["build_ms"] if call.answer else None,
        )
        return tried

    def standings(self, season: str, as_of: date, notes: Sequence[features.AskedNote],
                  correlation_id: Optional[str] = None) -> Standings:
        """Which parts of each of `notes` still hold on the morning of `as_of`. With none there is
        nothing to ask."""
        if not notes:
            return Standings(available=True)
        if not self.enabled:
            return Standings.unavailable(NOT_CONFIGURED)
        body: features.StandingRequest = {"season": season, "as_of": as_of.isoformat(), "notes": list(notes)}
        told, call = self._put(
            Standings, features.NOTES_STANDING, lambda: body,
            lambda answer: Standings.from_answer(answer, as_of, len(notes)), STANDINGS_READ_TIMEOUT_SECONDS, correlation_id,
        )
        self._tell("engine_notes_standing", told, call, as_of=as_of.isoformat(), notes=len(notes))
        return told

    def status_fit(self, samples: Sequence[features.StatusSample], correlation_id: Optional[str] = None) -> FittedStatuses:
        """The chance behind each injury status, fitted on `samples`."""
        if not self.enabled:
            return FittedStatuses.unavailable(NOT_CONFIGURED)
        body: features.StatusFitRequest = {"samples": list(samples)}
        fitted, call = self._put(
            FittedStatuses, features.STATUS_FIT, lambda: body,
            lambda answer: FittedStatuses.from_answer(answer, len(samples)), STATUS_FIT_READ_TIMEOUT_SECONDS, correlation_id,
        )
        self._tell("engine_status_fit", fitted, call, samples=len(samples),
                   adopted=fitted.fit["adopted"] if fitted.fit else None)
        return fitted

    def scored(self, as_of: date, game_date: date, weights: Mapping[str, float],
               players: Sequence[features.ScoredPlayer], steps_of: Optional[str] = None,
               correlation_id: Optional[str] = None) -> ScoredNight:
        """How the rows stored on the morning of `as_of` did on the night of `game_date`. `players`
        is every player whose team played: his stored `line` and `raw`, his `age`, his `average`
        so far, and what he `had` (None: he sat). `steps_of`, the season, asks for the steps
        behind every line too; a night the engine can't tell them of is scored without."""
        if not self.enabled:
            return ScoredNight.unavailable(NOT_CONFIGURED)
        body: features.ScoreRequest = {"as_of": as_of.isoformat(), "game_date": game_date.isoformat(),
                                       "weights": dict(weights), "players": list(players)}
        if steps_of is not None:
            body["steps"] = {"season": steps_of}
        scored, call = self._put(
            ScoredNight, features.MORNING_SCORE, lambda: body, lambda answer: ScoredNight.from_answer(answer, body),
            SCORE_READ_TIMEOUT_SECONDS if steps_of is None else STEPS_READ_TIMEOUT_SECONDS, correlation_id,
        )
        self._tell("engine_night_scored", scored, call, as_of=as_of.isoformat(), game_date=game_date.isoformat(),
                   players=len(players), played=scored.played, no_steps=scored.no_steps)
        return scored

    def night(self, day: date, players: Sequence[int], correlation_id: Optional[str] = None) -> PricedNight:
        """What the engine says now of these players' games on `day`, from the state it holds:
        nothing is read or built for it."""
        if not self.enabled:
            return PricedNight.unavailable(NOT_CONFIGURED)
        body: features.LinesRequest = {"players": list(players), "start": day.isoformat(), "end": day.isoformat()}
        priced, call = self._put(
            PricedNight, features.LINES, lambda: body, lambda answer: PricedNight.from_answer(answer, body),
            LINES_READ_TIMEOUT_SECONDS, correlation_id,
        )
        self._tell("engine_night_priced", priced, call, day=day.isoformat(), asked=len(players),
                   priced=len(priced.prices), teamless=list(priced.teamless) or None, state=priced.state or None)
        return priced

    def refit(self, seasons: Sequence[str], weights: Mapping[str, float], preseason: Coefficients,
              correlation_id: Optional[str] = None) -> RefitModel:
        """The model's numbers fitted again on `seasons`, and how they did on seasons they had not
        seen: minutes of the engine's work, which answers 409 while it is at another. `weights`: what
        each stat is worth in points."""
        if not self.enabled:
            return RefitModel.unavailable(NOT_CONFIGURED)
        body: features.RefitRequest = {"seasons": list(seasons), "weights": dict(weights),
                                       "preseason": preseason_coefficients(preseason)}
        found, call = self._put(RefitModel, features.REFIT, lambda: body, RefitModel.from_answer,
                                REFIT_READ_TIMEOUT_SECONDS, correlation_id)
        refit = found.refit
        self._tell("engine_refit", found, call, seasons=len(body["seasons"]),
                   held_to=refit["held_to"] if refit else None, passes=refit["passes"] if refit else None)
        return found

    def trial(self, version: int, season: str, nights: Sequence[date], weights: Mapping[str, float],
              correlation_id: Optional[str] = None) -> RefitTrial:
        """Refit `version` (its number in nba.model_versions) held to the numbers in force on `nights`, which
        are over. A night whose morning was not saved is passed over."""
        if not self.enabled:
            return RefitTrial.unavailable(NOT_CONFIGURED)
        body: features.TrialRequest = {"version": version, "season": season,
                                       "nights": [night.isoformat() for night in nights], "weights": dict(weights)}
        found, call = self._put(RefitTrial, features.REFIT_TRIAL, lambda: body,
                                lambda answer: RefitTrial.from_answer(answer, nights),
                                TRIAL_READ_TIMEOUT_SECONDS, correlation_id)
        self._tell("engine_trial", found, call, version=version, nights=len(nights),
                   outcome=found.trial["outcome"] if found.trial else None)
        return found

    def experiments(self, correlation_id: Optional[str] = None) -> TriedIdeas:
        """The ideas for the model and every run of each on past seasons."""
        if not self.enabled:
            return TriedIdeas.unavailable(NOT_CONFIGURED)
        body: features.ExperimentsRequest = {}
        found, call = self._put(TriedIdeas, features.EXPERIMENTS, lambda: body, TriedIdeas.from_answer,
                                EXPERIMENTS_READ_TIMEOUT_SECONDS, correlation_id)
        self._tell("engine_experiments", found, call, ideas=len(found.ideas),
                   runs=sum(len(idea["runs"]) for idea in found.ideas), model=found.model or None)
        return found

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
        from the facts given. With nobody rostered there is nothing to ask."""
        roster = sorted(set(roster))
        if not roster:
            return BuiltPreseason(available=True, version=coeffs.version)
        if not self.enabled:
            return BuiltPreseason.unavailable(NOT_CONFIGURED)
        built, call = self._put(
            BuiltPreseason, features.PRESEASON,
            lambda: preseason_request(target, coeffs, history, espn, adjustments, roster),
            lambda answer: BuiltPreseason.from_answer(answer, target, coeffs.version, espn, roster),
            PRESEASON_READ_TIMEOUT_SECONDS, correlation_id,
        )
        self._tell(
            "engine_preseason", built, call,
            target=target,
            coefficients=coeffs.version,
            roster=len(roster),
            history=sum(len(rows) for rows in history.values()),
            espn=len(espn),
            adjustments=len(adjustments),
            players=len(built.breakdowns),
            skipped=len(built.skipped),
            build_ms=call.answer["ms"] if call.answer else None,
        )
        return built


def engine_client_from_settings(settings: Any = default_settings) -> EngineClient:
    """The client the pipelines and the editor use."""
    return EngineClient.from_settings(settings)
