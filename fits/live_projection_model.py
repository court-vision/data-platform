"""
The live projection: every player's line for each game his team has left, as of
this morning (the Live rankings plan, step 2).

The preseason projection (fits/projection_model.py) stops on Oct 31. The
stopgap that followed (backend `services.draft_in_season`) blends it with this
season's per-game line at one weight, counts every game the same whoever else
was on the floor, and knows an absence as a flag with no end. This model prices
the rest of the season in three parts that are updated separately:

- **Skill**: what he does per minute. Each stat has its own weight for the
  preseason projection, in minutes for the per-minute volumes and in attempts
  for the three shooting percentages, because a free-throw percentage settles
  far more slowly than a rebound rate. Points are derived from the makes.
  He has two sets of them (`LiveProjection.rates_on`). The season's are what
  he is expected to do over the games left, a young player's growth in it
  included. The near ones are what he does now (`rates_of` at a `Level`): the
  projection's part is taken at the level the league has played to so far this
  season against its projections (`league_level`), and little or none of that
  growth is in them, because it has not happened yet. A game today reads the
  near rates, and they close to the season's over the days after it.
- **Role**: his minutes, and his share of the offense, in a given situation.
  Every game this season is filed under how many of the team's regulars'
  minutes were missing that night. His minutes for a game still to come start
  from his recent ones (a half-life in games) and move by the difference
  between the minutes expected to be missing then and the minutes that were
  missing in his games so far, at a slope that is steep for a bench player and
  nearly flat for a 34-minute starter, and that leans on his own games once he
  has enough of them. So a fill-in's line is the big one while the starter is
  expected to be out, and his usual one after. The slope is steeper for his
  team's next game than for the rest of the season and fades game by game
  (`game_slope`): a fill-in takes most of an absent starter's minutes at once,
  and less of them as the absence runs on. A missing teammate's minutes
  count for more when he plays the player's position and for less the further
  from it he plays (`Positions`): a guard out frees more minutes for the other
  guards than for the center. The preseason projection's minutes are blended
  in at a weight in games, small for his team's next game and growing back to
  the season's over the games after it (`game_prior_games`): what he has been
  playing says more about tonight than the projection does, and the projection
  says more about March than this month's rotation does. For the same reason
  his own newest games count for more in that next game than in the season's
  (`Role.recent`), and by less for a regular, whose night off or short night
  says little about the next one. In his first games
  back from an absence he gets a part of those minutes (`return_ramp`), a
  smaller one the more games he missed and most of them again by his third
  game; while he is still out, each game ahead is short by as much as it is
  likely to be one of those.
- **Games**: the chance he plays each remaining game. It is read off what
  regulars in his position did over eight seasons: of those who had just missed
  this many team games (none, one, two, ... or the whole season so far), the
  share who played the team's k-th game from then. So a healthy player is very
  likely to play tonight and a little less likely to play a game in March, and
  a player who is out comes back along the curve of players who were out as
  long. The whole curve is leaned on his projected games and on how many of
  this season's he has played, and it is a regular's: a player further down the
  bench sits more games that nothing announces, so his chances are a share of
  it, read off the minutes he has been playing (`play_share`), his newest games
  first for the games just ahead (`BenchShare`). On the second
  night of a back-to-back they are a share again (`second_night_share`): lower
  the more he plays, the older he is and the more of them he has sat this
  season, and above 1 at the end of the bench, who play when others rest. A known return
  date replaces the curve, and a player ruled out of his team's next game
  misses it for certain. A game his verdict gives another status (questionable,
  probable, ...) takes the chance behind that status instead, as players like
  him with it went on to play (refitted each morning, `services.status_refit`;
  the hand-set chance where too few games fit one). Without one, the next game
  is read off what the injury reports have and have not said (`Word`): a player
  listed out of the last game whose team has filed its next report without him
  is likely back, one whose team has not filed yet is likely still out, and one
  nobody ever listed sits by his coach's choice. The
  games after the next lean the same way, by half as much every
  `word_half_life` games.

A season note (`services.live_notes`) is the one input that is not measured:
its return date goes into the games part as a known absence, and its minutes
and share of the offense replace the role part's for as long as the note holds.

The output is a line per remaining game (`LiveProjection.games_ahead`), so any
window can be priced: the rest of the season is the sum of every game left, a
week is the sum of that week's. `timeline` is the same thing run-length
compressed for storage, and `window` prices a stretch of dates from it.

Pure: no database, no network. `fits/live_projection_fit.py` fits the
coefficients and backtests them, and `scripts/fit_live_projection.py` is its
entry point.

This is the Python copy of the model, and it stores nothing. Since step 6a of
"Facts in Python, processing in Rust" the pricing engine in the features
service holds the same model, rule for rule (`engine/src/model.rs` there), and
builds every stored morning; since step 6c the copy lives here in `fits/`,
outside the service (the image does not carry this folder, and nothing the
service runs may import it). It is what the offline fits measure, what records
the mornings the engine's parity test replays (`scripts/dump_engine_corpus.py`),
and what the stand-in answers with for the engine in this repository's tests
(tests/engine_standin.py). The facts it reads (`BoxLine`, `Prior`,
`Availability`) are the service's own shapes (services.live_projection_shapes).

A rule changed here alone changes no stored number, and leaves the fits
measuring a model that is no longer the one in use: change the engine with it,
and remake the engine's corpus.
"""

from __future__ import annotations

import math
from bisect import bisect_left
from dataclasses import dataclass, field, replace
from datetime import date
from typing import Iterable, Mapping, Optional, Sequence

from services.live_notes import RoleNote, holds
from services.live_projection_shapes import LINE_KEYS, Availability, BoxLine, Prior, Word

# Per-minute volumes, each with its own prior weight (in minutes)
VOLUME_KEYS: tuple[str, ...] = ("reb", "ast", "stl", "blk", "tov", "fga", "fg3a", "fta")
# The three shooting percentages, each with its own prior weight (in attempts)
SHOOTING: dict[str, tuple[str, str]] = {"fg2": ("fg2m", "fg2a"), "fg3": ("fg3m", "fg3a"), "ft": ("ftm", "fta")}
# What a change in his share of the offense scales: shots, free throws, assists, turnovers
USAGE_VOLUMES: tuple[str, ...] = ("fga", "fg3a", "fta", "ast", "tov")
# The line's stats that follow from those
USAGE_LINE_KEYS: tuple[str, ...] = ("pts", "fgm", "fga", "fg3m", "fg3a", "ftm", "fta", "ast", "tov")

# A percentage from very few attempts starts at the league's (PCT_PAD attempts of it)
LEAGUE_PCT: dict[str, float] = {"fg2": 0.52, "fg3": 0.355, "ft": 0.77}
PCT_PAD = 50.0

# How many team games a player has just missed, as buckets: the return curve is
# fitted per bucket. One more bucket holds players who have not played this season.
STREAK_BUCKETS: tuple[int, ...] = (0, 1, 2, 3, 5, 8, 13, 21)
PRE_DEBUT = len(STREAK_BUCKETS)
BUCKETS = PRE_DEBUT + 1
HORIZON = 70                    # team games ahead the curves are measured over

REGULAR_MINUTES = 20.0          # a "regular": established minutes at or above this
ESTABLISHED_GAMES = 5.0         # the projection's weight in a player's established minutes
MAX_MINUTES = 42.0
SEASON_GAMES = 82.0
MIN_PLAY_SHARE, MAX_PLAY_SHARE = 0.2, 0.98
MAX_PLAY_CHANCE = 0.99
SECOND_NIGHT_AGE = 27.0         # the age a second night's share is fitted at (`second_night_share`)
MAX_SECOND_NIGHT_SHARE = 2.0    # above this a fitted share is a mistake, not a bench's night
# What the injury reports can say of a next game no status puts in doubt (`word_chance`)
WORDS: tuple[str, ...] = ("available", "cleared", "carried", "quiet")
DEVELOPING = (("u22", 22.0), ("u24", 24.0))     # age up to: the in-season development buckets


def bucket(streak: int) -> int:
    """The return-curve bucket for a player who has missed `streak` straight team games."""
    for i in range(len(STREAK_BUCKETS) - 1, -1, -1):
        if streak >= STREAK_BUCKETS[i]:
            return i
    return 0


def usage_of(stats: Mapping[str, float]) -> float:
    """Possessions a line uses: shots, trips to the line and turnovers."""
    return float(stats.get("fga", 0.0)) + 0.44 * float(stats.get("fta", 0.0)) + float(stats.get("tov", 0.0))


# ---- positions ----------------------------------------------------------------------------

# nba.players.position is letters of G, F and C ("G", "F-C", "C-F", ...). A player
# with none counts as playing all three.
POSITION_LETTERS = "GFC"
# The overlap of a player with no position with anyone: where a vacated minute
# counts what it always has, whatever the lift.
UNKNOWN_OVERLAP = 0.6


def _letters(position: Optional[str]) -> frozenset[str]:
    letters = frozenset(c for c in (position or "").upper() if c in POSITION_LETTERS)
    return letters or frozenset(POSITION_LETTERS)


def _first_letter(position: Optional[str]) -> Optional[str]:
    return next((c for c in (position or "").upper() if c in POSITION_LETTERS), None)


def position_overlap(a: Optional[str], b: Optional[str]) -> float:
    """How close two players' positions are: 1.0 for the same first letter, 0.6
    for a letter in common, 0.0 for a guard and a center with no forward on
    either side, 0.3 otherwise (a forward and a guard or a center).

    Set by hand from how a regular's absence moved each teammate's minutes in
    the breakout backtest (Dec 2026: +2.9 minutes at his position, +1.4 to +1.7
    next to it, +0.4 guard against center); what is fitted is the lift on it.
    """
    sa, sb = _letters(a), _letters(b)
    if sa & sb:
        fa, fb = _first_letter(a), _first_letter(b)
        return 1.0 if (fa is not None and fa == fb) else 0.6
    return 0.3 if "F" in (sa | sb) else 0.0


@dataclass(frozen=True)
class Positions:
    """Where each player plays (nba.players.position), and the coefficients'
    `position_lift`: how much more a teammate's vacated minute counts for a
    player close to his position. With no lift every vacated minute counts the
    same for everyone, which is the model as it was before positions."""

    of: Mapping[int, str] = field(default_factory=dict)
    lift: float = 0.0

    def weight(self, player: int, teammate: int) -> float:
        """What one of `teammate`'s minutes, vacated, counts for `player`."""
        if not self.lift:
            return 1.0
        return 1.0 + self.lift * (position_overlap(self.of.get(player), self.of.get(teammate)) - UNKNOWN_OVERLAP)


# The largest lift that leaves a guard's minute worth something to a center
MAX_POSITION_LIFT = 1.0 / UNKNOWN_OVERLAP


@dataclass(frozen=True)
class Coefficients:
    """Everything fitted, with where it came from (static/live_projection_coefficients.json)."""

    plays: Sequence[Sequence[float]]            # [bucket][k]: share who play the k-th team game from now
    played_once_back: Sequence[float]           # [bucket]: share of games played once back, the curve's level
    lean_prior_share: float                     # per unit of the projection's games share
    lean_attendance: float                      # per unit of this season's games played share
    mean_prior_share: float
    mean_attendance: float
    minutes_prior_games: float                  # the projection's weight on minutes, in games
    minutes_half_life: float                    # games after which a game's minutes count half
    situation_slope: float                      # minutes gained per vacated minute, at the bench end
    own_slope_ridge: float                      # how long the pooled slope outweighs his own games
    usage_slope: float                          # share of the offense gained per vacated possession
    development: Mapping[str, float]            # bucket -> per-minute growth during the season
    prior_weights: Mapping[str, float]          # VOLUME_KEYS in minutes, SHOOTING keys in attempts
    version: str = "unversioned"
    position_lift: float = 0.0                  # extra weight of a vacated minute per unit of position overlap
    near_slope: Optional[float] = None          # the situation slope for his team's next game (None: as the rest)
    near_half_life: float = 0.0                 # games ahead after which the near slope's extra counts half
    near_prior_games: Optional[float] = None    # the projection's weight on minutes for his team's next game (None: as the rest)
    near_prior_half_life: float = 0.0           # games ahead after which half of the gap to the season's weight is closed
    near_memory: Optional[float] = None         # as `minutes_half_life`, for his team's next game (None: as the rest)
    near_memory_half_life: float = 0.0          # games ahead after which the near memory counts half
    near_memory_regular: Optional[float] = None     # usual minutes at which it counts nothing (None: the same for everyone)
    near_development: Mapping[str, float] = field(default_factory=dict)     # bucket -> the growth already there tonight
    near_level_minutes: float = 0.0             # league minutes at which its level so far counts half
    near_rates_half_life: float = 0.0           # days ahead after which the near rates count half (0: no near rates)
    role_minutes: Sequence[float] = ()          # recent minutes a game at which `role_shares` are fitted, rising
    role_shares: Sequence[float] = ()           # his chances as a share of a regular's at each (`play_share`)
    available: Sequence[Optional[float]] = ()   # [bucket]: a regular's next game, named available for it
    cleared: Sequence[Optional[float]] = ()     # [bucket]: his team filed without naming him
    carried: Sequence[Optional[float]] = ()     # [bucket]: out of the last game, his team not filed yet
    quiet: Sequence[Optional[float]] = ()       # [bucket]: missed the last game and was never on a report
    word_half_life: float = 0.0                 # games after which the next game's chance moves the curve half as much
    second_minutes: Sequence[float] = ()        # recent minutes a game at which `second_shares` are fitted, rising
    second_shares: Sequence[float] = ()         # his chances on a second night over another night's (`second_night_share`)
    second_age: float = 0.0                     # how much lower for a regular ten years older
    second_out: float = 0.0                     # how much lower for a regular who is not back yet
    second_own: float = 0.0                     # the second nights of his own it takes to count as much as those
    return_minutes: Sequence[float] = ()        # usual minutes a game the three below are fitted at, rising (none: no ramp)
    return_one: Sequence[float] = ()            # the share of his minutes he is short of, first game back from one missed
    return_long: Sequence[float] = ()           # the same after a long absence
    return_half_life: float = 0.0               # games missed after which half of the way from one to the other is gone
    return_fade: float = 0.0                    # how much of it is left in each game he plays after that
    debut_short: Sequence[float] = ()           # the same for a season's first game, when his team's opener has gone by
    debut_fade: float = 0.0

    @classmethod
    def from_json(cls, doc: Mapping) -> "Coefficients":
        games = doc["games"]
        minutes = doc["minutes"]
        lift = float(minutes.get("position_lift", 0.0))
        if not 0.0 <= lift <= MAX_POSITION_LIFT:
            raise ValueError(f"position_lift {lift} is outside 0 to {MAX_POSITION_LIFT:.3f}")
        near = minutes.get("near_slope")
        near = None if near is None else float(near)
        near_half_life = float(minutes.get("near_half_life", 0.0))
        if near is not None and not near >= 0.0:
            raise ValueError(f"near_slope {near} is below 0")
        if not near_half_life >= 0.0:
            raise ValueError(f"near_half_life {near_half_life} is below 0")
        near_prior = minutes.get("near_prior_games")
        near_prior = None if near_prior is None else float(near_prior)
        near_prior_half_life = float(minutes.get("near_prior_half_life", 0.0))
        if near_prior is not None and not near_prior >= 0.0:
            raise ValueError(f"near_prior_games {near_prior} is below 0")
        if not near_prior_half_life >= 0.0:
            raise ValueError(f"near_prior_half_life {near_prior_half_life} is below 0")
        near_memory = minutes.get("near_memory")
        near_memory = None if near_memory is None else float(near_memory)
        if near_memory is not None and not 0.0 < near_memory < math.inf:
            raise ValueError(f"near_memory {near_memory} is not above 0")
        near_memory_half_life = float(minutes.get("near_memory_half_life", 0.0))
        if not 0.0 <= near_memory_half_life < math.inf:
            raise ValueError(f"near_memory_half_life {near_memory_half_life} is below 0 or not a number")
        near_memory_regular = minutes.get("near_memory_regular")
        near_memory_regular = None if near_memory_regular is None else float(near_memory_regular)
        if near_memory_regular is not None and not 0.0 < near_memory_regular < math.inf:
            raise ValueError(f"near_memory_regular {near_memory_regular} is not above 0")
        near_rates = doc.get("near_rates") or {}
        near_development = {k: float(v) for k, v in (near_rates.get("development") or {}).items()}
        if not all(-1.0 < v < math.inf for v in near_development.values()):
            raise ValueError(f"near_rates development {near_development} is not a growth")
        level_minutes = float(near_rates.get("level_minutes", 0.0))
        if not 0.0 <= level_minutes < math.inf:
            raise ValueError(f"near_rates level_minutes {level_minutes} is below 0 or not a number")
        rates_half_life = float(near_rates.get("half_life_days", 0.0))
        if not 0.0 <= rates_half_life < math.inf:
            raise ValueError(f"near_rates half_life_days {rates_half_life} is below 0 or not a number")
        role = games.get("role") or {}
        role_minutes = tuple(float(v) for v in role.get("minutes") or ())
        role_shares = tuple(float(v) for v in role.get("shares") or ())
        if len(role_minutes) != len(role_shares) or not all(a < b for a, b in zip(role_minutes, role_minutes[1:])):
            raise ValueError(f"role minutes {role_minutes} do not rise with a share each")
        if not all(0.0 < v <= 1.0 for v in role_shares):
            raise ValueError(f"role shares {role_shares} are not shares")
        words = games.get("words") or {}
        said = {name: tuple(None if v is None else float(v) for v in words.get(name) or ()) for name in WORDS}
        for name, by in said.items():
            if words and (len(by) != PRE_DEBUT or None in by[1:] or (name in ("available", "cleared") and by[0] is None)):
                raise ValueError(f"words {name} needs a chance for each of the {PRE_DEBUT} buckets")
            if not all(v is None or 0.0 <= v <= 1.0 for v in by):
                raise ValueError(f"words {name} {by} are not chances")
        word_half_life = float(words.get("half_life", 0.0))
        if not 0.0 <= word_half_life < math.inf:
            raise ValueError(f"words half_life {word_half_life} is below 0 or not a number")
        second = games.get("second_nights") or {}
        second_minutes = tuple(float(v) for v in second.get("minutes") or ())
        second_shares = tuple(float(v) for v in second.get("shares") or ())
        if len(second_minutes) != len(second_shares) or not all(a < b for a, b in zip(second_minutes, second_minutes[1:])):
            raise ValueError(f"second_nights minutes {second_minutes} do not rise with a share each")
        if not all(0.0 < v <= MAX_SECOND_NIGHT_SHARE for v in second_shares):
            raise ValueError(f"second_nights shares {second_shares} are not above 0 and at most {MAX_SECOND_NIGHT_SHARE}")
        slopes = {name: float(second.get(name, 0.0)) for name in ("age", "out")}
        if not all(-1.0 < v < 1.0 for v in slopes.values()):
            raise ValueError(f"second_nights {slopes} are not parts of a share")
        second_own = float(second.get("own", 0.0))
        if second and not 0.0 < second_own < math.inf:
            raise ValueError(f"second_nights own {second_own} is not above 0")
        back = minutes.get("return") or {}
        ramp = {name: tuple(float(v) for v in back.get(name) or ()) for name in ("minutes", "one", "long", "debut")}
        if not all(a < b for a, b in zip(ramp["minutes"], ramp["minutes"][1:])):
            raise ValueError(f"return minutes {ramp['minutes']} do not rise")
        for name in ("one", "long", "debut"):
            if len(ramp[name]) != len(ramp["minutes"]) or not all(0.0 <= v < 1.0 for v in ramp[name]):
                raise ValueError(f"return {name} {ramp[name]} is not a share of his minutes at each of {ramp['minutes']}")
        return_half_life = float(back.get("half_life", 0.0))
        if back and not 0.0 < return_half_life < math.inf:
            raise ValueError(f"return half_life {return_half_life} is not above 0")
        fades = {name: float(back.get(name, 0.0)) for name in ("fade", "debut_fade")}
        if not all(0.0 <= v < 1.0 for v in fades.values()):
            raise ValueError(f"return fades {fades} are not shares")
        return cls(
            plays=tuple(tuple(float(v) for v in row) for row in games["plays"]),
            played_once_back=tuple(float(v) for v in games["played_once_back"]),
            lean_prior_share=float(games["lean_prior_share"]),
            lean_attendance=float(games["lean_attendance"]),
            mean_prior_share=float(games["mean_prior_share"]),
            mean_attendance=float(games["mean_attendance"]),
            minutes_prior_games=float(minutes["prior_games"]),
            minutes_half_life=float(minutes["half_life"]),
            situation_slope=float(minutes["situation_slope"]),
            own_slope_ridge=float(minutes["own_slope_ridge"]),
            usage_slope=float(doc["usage_slope"]),
            development={k: float(v) for k, v in (doc.get("development") or {}).items()},
            prior_weights={k: float(v) for k, v in doc["prior_weights"].items()},
            version=str(doc.get("version", "unversioned")),
            position_lift=lift,
            near_slope=near,
            near_half_life=near_half_life,
            near_prior_games=near_prior,
            near_prior_half_life=near_prior_half_life,
            near_memory=near_memory,
            near_memory_half_life=near_memory_half_life,
            near_memory_regular=near_memory_regular,
            near_development=near_development,
            near_level_minutes=level_minutes,
            near_rates_half_life=rates_half_life,
            role_minutes=role_minutes,
            role_shares=role_shares,
            word_half_life=word_half_life,
            second_minutes=second_minutes,
            second_shares=second_shares,
            second_age=slopes["age"],
            second_out=slopes["out"],
            second_own=second_own,
            return_minutes=ramp["minutes"],
            return_one=ramp["one"],
            return_long=ramp["long"],
            return_half_life=return_half_life,
            return_fade=fades["fade"],
            debut_short=ramp["debut"],
            debut_fade=fades["debut_fade"],
            **said,
        )

    def to_json(self) -> dict:
        return {
            "version": self.version,
            "games": {
                "streak_buckets": list(STREAK_BUCKETS),
                "plays": [[round(v, 4) for v in row] for row in self.plays],
                "played_once_back": [round(v, 4) for v in self.played_once_back],
                "lean_prior_share": round(self.lean_prior_share, 4),
                "lean_attendance": round(self.lean_attendance, 4),
                "mean_prior_share": round(self.mean_prior_share, 4),
                "mean_attendance": round(self.mean_attendance, 4),
                **({"role": {"minutes": list(self.role_minutes), "shares": list(self.role_shares)}}
                   if self.role_minutes else {}),
                **({"words": {**{name: list(getattr(self, name)) for name in WORDS}, "half_life": self.word_half_life}}
                   if self.cleared else {}),
                **({"second_nights": {"minutes": list(self.second_minutes), "shares": list(self.second_shares),
                                      "age": self.second_age, "out": self.second_out, "own": self.second_own}}
                   if self.second_minutes else {}),
            },
            "minutes": {
                "prior_games": self.minutes_prior_games,
                "half_life": self.minutes_half_life,
                "situation_slope": self.situation_slope,
                "own_slope_ridge": self.own_slope_ridge,
                "position_lift": self.position_lift,
                **({"near_slope": self.near_slope, "near_half_life": self.near_half_life}
                   if self.near_slope is not None else {}),
                **({"near_prior_games": self.near_prior_games, "near_prior_half_life": self.near_prior_half_life}
                   if self.near_prior_games is not None else {}),
                **({"near_memory": self.near_memory, "near_memory_half_life": self.near_memory_half_life,
                    **({"near_memory_regular": self.near_memory_regular} if self.near_memory_regular is not None else {})}
                   if self.near_memory is not None else {}),
                **({"return": {"minutes": list(self.return_minutes), "one": list(self.return_one),
                               "long": list(self.return_long), "half_life": self.return_half_life,
                               "fade": self.return_fade, "debut": list(self.debut_short),
                               "debut_fade": self.debut_fade}}
                   if self.return_minutes else {}),
            },
            "usage_slope": self.usage_slope,
            "development": dict(self.development),
            **({"near_rates": {"development": dict(self.near_development), "level_minutes": self.near_level_minutes,
                               "half_life_days": self.near_rates_half_life}}
               if self.near_rates_half_life else {}),
            "prior_weights": dict(self.prior_weights),
        }


# ---- inputs ---------------------------------------------------------------------------


def prior_share(prior: Prior) -> Optional[float]:
    """The share of a full season he was projected to play; None when unknown."""
    if prior.games is None:
        return None
    return min(max(prior.games, 0.0) / SEASON_GAMES, 1.0)


def prior_usage(prior: Prior) -> float:
    """His projected share of the offense, in possessions a game."""
    return usage_of(prior.per_game)


# A player's standing verdicts, oldest first: each verdict's date, and the chance behind its status
# (None: a status with none)
Status = Sequence[tuple[date, Optional[float]]]


@dataclass(frozen=True)
class Member:
    """A team's regular on the morning's roster."""

    player_id: int
    established: float                          # minutes a game
    usage: float                                # possessions a game
    streak: int                                 # team games missed in a row (0: played the last one)
    pre: bool = False                           # has not played this season


@dataclass
class PlayerState:
    """One player as the model sees him this morning."""

    player_id: int
    team: Optional[str]
    minutes: list[float] = field(default_factory=list)      # each game this season, oldest first
    vacated: list[float] = field(default_factory=list)      # regulars' minutes missing from his team that game
    vacated_usage: list[float] = field(default_factory=list)
    current: list[bool] = field(default_factory=list)       # whether the game was for his current team
    totals: dict[str, float] = field(default_factory=dict)  # this season, LINE_KEYS and "min"
    streak: int = 0
    pre: bool = False
    team_played: int = 0
    prior: Optional[Prior] = None
    age: Optional[float] = None
    gap: int = 0                                # his team's games he missed before he last came back (0: never away)
    back: int = 0                               # games he has played since, that one included
    nights: tuple[int, int] = (0, 0)            # this season's back-to-backs he played the first night of, and the
                                                # second nights of those he played too

    @property
    def n(self) -> int:
        return len(self.minutes)

    @property
    def established(self) -> float:
        return established(sum(self.minutes), self.n, self.prior.minutes if self.prior else None)


@dataclass
class Morning:
    """A season as known on `as_of`: games before it are played, and so are the games of `as_of`
    already over (`build_morning`'s `finished`)."""

    as_of: date
    players: dict[int, PlayerState]
    rosters: dict[str, list[Member]]            # each team's regulars
    ahead: dict[str, list[date]]                # each team's remaining game dates, `as_of` included
                                                # unless its game that day is over
    positions: Positions = field(default_factory=Positions)
    last: dict[str, date] = field(default_factory=dict)     # the day of each team's latest game


def established(total: float, games: int, prior: Optional[float]) -> float:
    """A per-game level from this season's games, with the projection worth five more."""
    if prior is not None:
        return (total + ESTABLISHED_GAMES * prior) / (games + ESTABLISHED_GAMES)
    return total / games if games else 0.0


def build_morning(
    lines: Iterable[BoxLine],
    priors: Mapping[int, Prior],
    ahead: Mapping[str, Sequence[date]],
    as_of: date,
    *,
    teams: Optional[Mapping[int, str]] = None,
    ages: Optional[Mapping[int, float]] = None,
    positions: Optional[Positions] = None,
    finished: Iterable[str] = (),
) -> Morning:
    """The season so far, with every game filed under who was missing from it.

    A player is on a team's roster on a night when his nearest games around it
    are for that team: the box scores do not carry rosters, and a player who
    did not play has no line. `teams` says where a player is now when the box
    scores cannot: a projected player who has not played yet this season, or
    one traded since his last game. Without it a player belongs to the team he
    last played for. `positions` weighs each missing regular's minutes by how
    close he plays to the player they are counted for.

    `finished` are the games of `as_of` itself that are over (their lines are in): they count as
    played, and their teams' remaining games start after `as_of`. So a team's outlook moves on the
    moment its game ends, to what it would be the next morning. Without it (every morning, and the
    fit) the day's games are all still ahead.
    """
    teams = teams or {}
    ages = ages or {}
    positions = positions or Positions()
    finished = frozenset(finished)
    played = sorted((l for l in lines if l.game_date < as_of or (l.game_date == as_of and l.game_id in finished)),
                    key=lambda l: (l.game_date, l.game_id, l.player_id))
    # the teams whose game of `as_of` is over: a team plays once a day
    done = {l.team for l in played if l.game_date == as_of}

    # each team's games in order, and each player's games in order
    team_games: dict[str, list[tuple[date, str]]] = {}
    for l in played:
        team_games.setdefault(l.team, [])
    seen: set[tuple[str, str]] = set()
    for l in played:
        if (l.team, l.game_id) not in seen:
            seen.add((l.team, l.game_id))
            team_games[l.team].append((l.game_date, l.game_id))
    number = {(team, game_id): i for team, games in team_games.items() for i, (_d, game_id) in enumerate(games)}
    by_player: dict[int, list[BoxLine]] = {}
    for l in played:
        by_player.setdefault(l.player_id, []).append(l)

    # (team, game number) -> minutes and possessions of the regulars who sat it out
    vacated: dict[tuple[str, int], float] = {}
    vacated_usage: dict[tuple[str, int], float] = {}
    # (team, game number) -> those regulars and their minutes, in the order they were filed
    away: dict[tuple[str, int], list[tuple[int, float]]] = {}
    # (team) -> the players who sat out its latest game: Member rows, regular or not
    sitting: dict[str, list[Member]] = {}
    latest = {team: len(games) - 1 for team, games in team_games.items()}

    def absent(team: str, game: int, pid: int, minutes: float, usage: float, streak: int, pre: bool) -> None:
        if minutes >= REGULAR_MINUTES:
            vacated[(team, game)] = vacated.get((team, game), 0.0) + minutes
            vacated_usage[(team, game)] = vacated_usage.get((team, game), 0.0) + usage
            away.setdefault((team, game), []).append((pid, minutes))
        if game == latest.get(team):
            sitting.setdefault(team, []).append(Member(pid, minutes, usage, streak, pre))

    def vacated_for(pid: int, key: tuple[str, int]) -> float:
        """The regulars' minutes missing from that game, as they count for `pid`."""
        if not positions.lift:
            return vacated.get(key, 0.0)
        total = 0.0
        for teammate, minutes in away.get(key, ()):
            total += minutes * positions.weight(pid, teammate)
        return total

    final: dict[int, tuple[float, float]] = {}      # player -> established minutes and usage now
    home: dict[int, str] = {}                       # player -> the team he is on this morning
    since: dict[int, int] = {}                      # player -> that team's games since he last played
    returned: dict[int, tuple[int, int]] = {}       # player -> the games missed before his latest return, and which game it was
    for pid, games in by_player.items():
        prior = priors.get(pid)
        pm = prior.minutes if prior else None
        pu = prior_usage(prior) if prior else None
        n = 0
        msum = usum = 0.0
        before: list[tuple[float, float]] = []      # established minutes and usage going into each game
        for l in games:
            before.append((established(msum, n, pm), established(usum, n, pu)))
            n += 1
            msum += l.minutes
            usum += usage_of(l.stats)
        final[pid] = (established(msum, n, pm), established(usum, n, pu))

        first = games[0]
        g0 = number[(first.team, first.game_id)]
        if prior is not None:
            # before his first game: out for his team from its opener
            for game in range(g0):
                absent(first.team, game, pid, pm, pu, game + 1, True)
        for i in range(1, len(games)):
            a, b = games[i - 1], games[i]
            ga, gb = number[(a.team, a.game_id)], number[(b.team, b.game_id)]
            est, use = before[i]
            missed = 0
            if a.team == b.team:
                for game in range(ga + 1, gb):
                    missed += 1
                    absent(b.team, game, pid, est, use, game - ga, False)
            else:
                # traded between the two: out for the old team until he plays for the new one
                for game in range(ga + 1, len(team_games[a.team])):
                    if team_games[a.team][game][0] >= b.game_date:
                        break
                    missed += 1
                    absent(a.team, game, pid, est, use, game - ga, False)
            if missed:
                returned[pid] = (missed, i)

        last = games[-1]
        gl = number[(last.team, last.game_id)]
        est, use = final[pid]
        now = teams.get(pid) or last.team
        home[pid] = now
        if now == last.team:
            for game in range(gl + 1, len(team_games[last.team])):
                absent(last.team, game, pid, est, use, game - gl, False)
            since[pid] = latest[last.team] - gl
        else:
            # moved since his last game: out for the new team's games since then
            missed = 0
            for game, (day, _gid) in enumerate(team_games.get(now, [])):
                if day > last.game_date:
                    missed += 1
                    absent(now, game, pid, est, use, missed, False)
            since[pid] = missed

    # projected players who have not played yet: out for every game of the team they are on
    waiting: dict[int, str] = {}
    for pid, team in teams.items():
        prior = priors.get(pid)
        if pid in by_player or prior is None or team not in team_games:
            continue
        waiting[pid] = team
        for game in range(len(team_games[team])):
            absent(team, game, pid, prior.minutes, prior_usage(prior), game + 1, True)

    rosters: dict[str, list[Member]] = {team: [] for team in team_games}
    for pid, team in home.items():
        if since[pid] == 0 and team in rosters and final[pid][0] >= REGULAR_MINUTES:
            rosters[team].append(Member(pid, final[pid][0], final[pid][1], 0, False))
    for team, members in sitting.items():
        rosters[team].extend(m for m in members if m.established >= REGULAR_MINUTES and (home.get(m.player_id, waiting.get(m.player_id)) == team))

    players: dict[int, PlayerState] = {}
    for pid, games in by_player.items():
        team = home[pid]
        totals = {k: 0.0 for k in LINE_KEYS}
        totals["min"] = 0.0
        gap, at = returned.get(pid, (0, len(games)))
        state = PlayerState(player_id=pid, team=team, totals=totals, prior=priors.get(pid), age=ages.get(pid),
                            streak=since[pid], team_played=len(team_games.get(team, [])), gap=gap, back=len(games) - at)
        had = played_too = 0
        for i, l in enumerate(games):
            key = (l.team, number[(l.team, l.game_id)])
            after = team_games[l.team][key[1] + 1:key[1] + 2]
            # not one for a player traded that day: he had no second night to play
            stayed = (games[i + 1].team if i + 1 < len(games) else team) == l.team
            if after and stayed and (after[0][0] - l.game_date).days == 1:
                had += 1
                played_too += i + 1 < len(games) and games[i + 1].game_id == after[0][1]
            state.minutes.append(float(l.minutes))
            state.vacated.append(vacated_for(pid, key))
            state.vacated_usage.append(vacated_usage.get(key, 0.0))
            state.current.append(l.team == team)
            for k in LINE_KEYS:
                totals[k] += float(l.stats.get(k, 0.0))
            totals["min"] += float(l.minutes)
        state.nights = (had, played_too)
        players[pid] = state
    for pid, team in waiting.items():
        totals = {k: 0.0 for k in LINE_KEYS}
        totals["min"] = 0.0
        played_games = len(team_games[team])
        players[pid] = PlayerState(player_id=pid, team=team, totals=totals, prior=priors[pid], age=ages.get(pid),
                                   streak=played_games, pre=True, team_played=played_games)

    return Morning(
        as_of=as_of, players=players, rosters=rosters,
        ahead={team: sorted(d for d in days if d > as_of or (d == as_of and team not in done))
               for team, days in ahead.items()},
        positions=positions,
        last={team: games[-1][0] for team, games in team_games.items()},
    )


# ---- games -------------------------------------------------------------------------------


def play_lean(state: PlayerState, coeffs: Coefficients) -> float:
    """How far his chances sit from his bucket's, as a factor: the share of games
    players like him play once back, leaned on his projected games and on how
    many of this season's he has played, against the bucket's own."""
    b = PRE_DEBUT if state.pre else bucket(state.streak)
    q = coeffs.played_once_back[b]
    if state.prior is None or q <= 0:
        return 1.0
    attended = (
        state.n / max(state.team_played, 1) if (state.n >= 5 and b == 0) else coeffs.mean_attendance
    )
    # Projected games unknown (an ESPN projection can carry none): no lean either way
    projected = prior_share(state.prior)
    share = projected if projected is not None else coeffs.mean_prior_share
    lean = (coeffs.lean_prior_share * (share - coeffs.mean_prior_share)
            + coeffs.lean_attendance * (attended - coeffs.mean_attendance))
    return min(max(q + lean, MIN_PLAY_SHARE), MAX_PLAY_SHARE) / q


def status_games(status: Optional[Status], days: Sequence[date], as_of: Optional[date]) -> dict[int, float]:
    """Game index -> the fitted chance his verdicts give that game.

    Each verdict speaks for his team's first game on or after its date (today's at the earliest),
    and a later verdict for the same game replaces an earlier one, whatever its status. A verdict
    whose status has no fitted chance says nothing more.
    """
    at: dict[int, Optional[float]] = {}
    for day, chance in status or ():
        i = bisect_left(days, max(day, as_of) if as_of is not None else day)
        if i < len(days):
            at[i] = chance
    return {i: chance for i, chance in at.items() if chance is not None}


def _between(at: Sequence[float], values: Sequence[float], x: float) -> float:
    """`values` at `x`: straight lines between the points of `at`, level past either end."""
    if x <= at[0]:
        return values[0]
    for i in range(1, len(at)):
        if x < at[i]:
            return values[i - 1] + (values[i] - values[i - 1]) * (x - at[i - 1]) / (at[i] - at[i - 1])
    return values[-1]


def play_share(minutes: Optional[float], coeffs: Coefficients) -> float:
    """A player's chances as a share of a regular's, by the minutes he has been playing
    (`Role.base`): straight lines between the fitted points, level past either end. 1.0 for a
    player with no game yet, whose curve is his own bucket's."""
    if minutes is None or not coeffs.role_minutes:
        return 1.0
    return _between(coeffs.role_minutes, coeffs.role_shares, minutes)


@dataclass(frozen=True)
class BenchShare:
    """`play_share` in each of his team's remaining games. Whether he is in the rotation tonight is
    read off his newest games when there is a near memory (`Role.near`), and off the season's further
    out, the near share's part halving every `half_life` games."""

    season: float = 1.0
    near: Optional[float] = None
    half_life: float = 0.0

    @classmethod
    def of(cls, minutes: Optional[float], near: Optional[float], coeffs: Coefficients) -> "BenchShare":
        """`minutes` and `near` are his recent minutes a game at the season's memory and at the near one."""
        return cls(season=play_share(minutes, coeffs), near=None if near is None else play_share(near, coeffs),
                   half_life=coeffs.near_memory_half_life)

    def at(self, game: int) -> float:
        """In his team's `game`-th remaining game (0: the next)."""
        if self.near is None:
            return self.season
        return self.season + (self.near - self.season) * 0.5 ** (game / self.half_life)


def second_nights(days: Sequence[date], last: Optional[date]) -> list[bool]:
    """Which of a team's remaining games are the second night of a back-to-back. `last` is the day
    of its latest game."""
    return [before is not None and (day - before).days == 1 for before, day in zip((last, *days), days)]


def second_night_share(
    minutes: Optional[float], lean: float, age: Optional[float], out: bool, nights: tuple[int, int],
    coeffs: Coefficients,
) -> float:
    """His chances on the second night of a back-to-back, as a share of another night's.

    Read off the minutes he has been playing (straight lines between the fitted points, level past
    either end), lower for an older regular and for one who is still `out`: a player just back is
    held out of them. Then off what he has done himself: `nights` is how many first nights he
    played this season that had a second, and how many of the second he played too. They are set
    against how often he would have played any other game, so a player who sits one in ten games
    anyway is not read as resting. 1.0 for a player with no game yet."""
    if minutes is None or not coeffs.second_minutes:
        return 1.0
    regular = min(minutes / REGULAR_MINUTES, 1.0)
    share = _between(coeffs.second_minutes, coeffs.second_shares, minutes)
    if age is not None:
        share -= coeffs.second_age * regular * (age - SECOND_NIGHT_AGE) / 10.0
    if out:
        share -= coeffs.second_out * regular
    had, played = nights
    usual = min(coeffs.plays[0][1] * lean, MAX_PLAY_CHANCE) * play_share(minutes, coeffs)
    weight = coeffs.second_own
    return max((weight * share + played) / (weight + had * usual), 0.0)


def absence_bucket(streak: int, pre: bool, known: Optional[Availability] = None) -> int:
    """The return curve a player is on. One ruled out of the next game is on that of a player who
    has missed one more, and one a note has out before the box scores can on that of one missed."""
    if pre:
        return PRE_DEBUT
    if known is not None and known.out_next:
        return bucket(streak + 1)
    if known is not None and known.out_now:
        return bucket(max(streak, 1))
    return bucket(streak)


def once_back(b: int, lean: float, coeffs: Coefficients, share: float = 1.0) -> float:
    """The share of his team's games a player on curve `b` plays once he is back."""
    return min(coeffs.played_once_back[b] * lean, MAX_PLAY_CHANCE) * share


def games_missed(streak: int, pre: bool, known: Optional[Availability] = None) -> Optional[int]:
    """How many of his team's games in a row he has missed going into the next one; None when he is
    not out: he played the last one, and nothing says he is out now or ruled out of the next."""
    if pre or streak > 0:
        return streak
    if known is not None and known.out_now:
        return 1
    return 0 if known is not None and known.out_next else None


def word_chance(b: int, word: Optional[Word], coeffs: Coefficients) -> Optional[float]:
    """A regular's chance to play his team's next game when no status puts it in doubt, by how many
    games he has just missed (`b`, his bucket) and what the injury reports have said (`Word`):
    he is named available, his team filed and he is not on the report, he was out and it has not
    filed, or he missed the last game without ever being on one. None where they say nothing the
    curve does not."""
    if word is None or b >= PRE_DEBUT:
        return None
    if word.available:
        by = coeffs.available
    elif b > 0 and not word.was_out:
        by = coeffs.quiet
    elif word.filed:
        by = coeffs.cleared
    elif b > 0:
        by = coeffs.carried
    else:
        return None
    return by[b] if by else None


def play_chances(
    streak: int,
    pre: bool,
    days: Sequence[date],
    lean: float,
    coeffs: Coefficients,
    known: Optional[Availability] = None,
    as_of: Optional[date] = None,
    status: Optional[Status] = None,
    word: Optional[Word] = None,
    share: BenchShare = BenchShare(),
    second: Sequence[bool] = (),
    night: float = 1.0,
) -> list[float]:
    """The chance he plays each of his team's remaining games.

    `lean` scales his bucket's curve (1.0: the bucket's own), and `share` is
    his part of a regular's chances in each (`play_share`). A player ruled
    out of the next game misses it for certain, and from the one after is a
    player who has missed one more. A known return date replaces the curve for
    a player who is out: nothing before it, the share he plays once back from
    it. One that has passed while he is still out is no longer believed. A
    note can say he is out when the box scores cannot yet (hurt last night):
    he is then a player who has missed a game. A game his verdicts give a
    fitted status (`status_games`) takes that status's chance, unless it is one
    of those he misses for certain.

    With no status for the next game its chance is read off `word`, unless a
    note already says he is out (`word_chance`). Whichever of the two gives it,
    the games after it follow it part of the way: the gap between that chance
    and the curve's own closes by half every `word_half_life` games. A healthy
    player with no status is the exception, since a report without him says
    nothing about next week.

    `second` marks the games that are the second night of a back-to-back (`second_nights`), and
    `night` is his share of his chances on one (`second_night_share`). It holds for a chance read
    off the curve or off a return date. Once a status or the reports have spoken for a game, his
    team has said whether he rests. And the chance of a player who was out of the last game and
    whose team has not filed yet (`carried`) is as low as he plays on second nights already: a
    share on top made it worse (Brier 0.1179 to 0.1207, 3,402 second nights of 2021 to 2025).
    """
    if known is not None and known.out_for_season:
        return [0.0] * len(days)
    b = absence_bucket(streak, pre, known)
    out_now = games_missed(streak, pre, known) is not None
    shift = 1 if known is not None and known.out_next and days else 0
    back_on = known.return_date if (known is not None and known.return_date is not None and out_now) else None
    if back_on is not None and as_of is not None and back_on < as_of:
        back_on = None
    curve = coeffs.plays[b]
    fitted = status_games(status, days, as_of)
    # the next game's chance where something nearer than the curve gives it, and how far the games
    # after it follow
    first = min(fitted[0], MAX_PLAY_CHANCE) if 0 in fitted else None
    follow = first is not None and not pre
    if first is None and not shift and not (known is not None and known.out_now):
        said = word_chance(b, word, coeffs)
        if said is not None:
            first = min(said, MAX_PLAY_CHANCE) * share.at(0)
            follow = b > 0
    gap = 0.0
    if follow and coeffs.word_half_life:
        gap = first - min(curve[1] * lean, MAX_PLAY_CHANCE) * share.at(0)
    chances: list[float] = []
    for k, day in enumerate(days, start=1):
        if shift and k == 1:
            chances.append(0.0)
        elif back_on is not None and day < back_on:
            chances.append(0.0)
        elif k - 1 in fitted:
            chances.append(min(fitted[k - 1], MAX_PLAY_CHANCE))
        elif k == 1 and first is not None and back_on is None:
            chances.append(first)
        else:
            if back_on is not None:
                chance = once_back(b, lean, coeffs, share.at(k - 1))
            else:
                chance = min(curve[min(k - shift, HORIZON)] * lean, MAX_PLAY_CHANCE) * share.at(k - 1)
                if gap:
                    chance = min(max(chance + gap * 0.5 ** ((k - 1) / coeffs.word_half_life), 0.0), MAX_PLAY_CHANCE)
            if second and second[k - 1]:
                chance = min(chance * night, MAX_PLAY_CHANCE)
            chances.append(chance)
    return chances


# ---- role and skill --------------------------------------------------------------------------


def situation_slope(minutes: float, slope: float) -> float:
    """Minutes gained per vacated minute: full for a bench player, nearly none at 34 a night."""
    return slope * min(max((34.0 - minutes) / 16.0, 0.15), 1.0)


def game_slope(coeffs: "Coefficients", game: Optional[int]) -> float:
    """The situation slope for his team's `game`-th remaining game (0: the next; None: the
    season's). It starts at the near slope and fades to the season's, its extra counting half
    every `near_half_life` games: a known absence moves tonight's minutes more than it moves the
    rest of the season's, where some of it will have been made up and part of what is expected
    will not happen."""
    s = coeffs.situation_slope
    if game is None or coeffs.near_slope is None or not coeffs.near_half_life:
        return s
    return s + (coeffs.near_slope - s) * 0.5 ** (game / coeffs.near_half_life)


def game_prior_games(coeffs: "Coefficients", game: Optional[int]) -> float:
    """The projection's weight on minutes, in games, for his team's `game`-th remaining game (0:
    the next; None: the season's). It starts at the near weight and grows back to the season's,
    half of the gap closing every `near_prior_half_life` games: the minutes he has been playing
    say more about tonight than the preseason projection does, and over the rest of the season
    roles drift back toward it."""
    k = coeffs.minutes_prior_games
    if game is None or coeffs.near_prior_games is None or not coeffs.near_prior_half_life:
        return k
    return k + (coeffs.near_prior_games - k) * 0.5 ** (game / coeffs.near_prior_half_life)


@dataclass(frozen=True)
class Recent:
    """His minutes over the games he has played, the newer ones counting for more."""

    base: float                 # minutes a game
    weight: float               # how many games that is worth
    seen: float                 # vacated minutes in the games it came from for his current team, weighted the same
    here: float                 # how many games that is worth

    def beside(self, other: "Recent", share: float) -> "Recent":
        """The two read as one, `share` of it this one's: each game counts what the two make of it."""
        ours, theirs = share * self.weight, (1.0 - share) * other.weight
        here, there = share * self.here, (1.0 - share) * other.here
        weight = ours + theirs
        seen = (here * self.seen + there * other.seen) / (here + there) if here + there > 0.0 else 0.0
        return Recent(base=(ours * self.base + theirs * other.base) / weight, weight=weight, seen=seen, here=here + there)


def recent_games(state: PlayerState, half: float) -> Recent:
    """The minutes of a player with a game this season, a game counting half as much every `half` games
    after it (0: every game the same)."""
    n = state.n
    weights = [0.5 ** ((n - 1 - j) / half) for j in range(n)] if half else [1.0] * n
    weight = sum(weights)
    base = sum(w * m for w, m in zip(weights, state.minutes)) / weight
    current = [(w, v) for w, v, c in zip(weights, state.vacated, state.current) if c]
    here = sum(w for w, _v in current)
    return Recent(base=base, weight=weight, seen=sum(w * v for w, v in current) / here if current else 0.0, here=here)


@dataclass(frozen=True)
class Role:
    """His minutes this season, as the role part reads them."""

    base: float                 # recent minutes a game
    weight: float               # how many games that is worth
    seen: float                 # vacated minutes in the games it came from, weighted the same
    slope: float                # minutes gained per vacated minute, at the season's slope
    prior: float                # the projection's minutes
    shape: float = 0.0          # his share of the pooled slope (`situation_slope` at 1)
    own: Optional[tuple[float, float]] = None   # his own games' covariance and variance, when they count
    ridge: float = 0.0          # how long the pooled slope outweighs them
    here: float = 0.0           # `Recent.here` of the games `seen` came from
    near: Optional[Recent] = None       # the same games as his team's next one reads them (`near_memory`)

    @property
    def usual(self) -> float:
        """The minutes he usually plays: his recent ones, with the projection's worth five games more."""
        return (self.base * self.weight + ESTABLISHED_GAMES * self.prior) / (self.weight + ESTABLISHED_GAMES)

    def recent(self, coeffs: Coefficients, game: Optional[int]) -> Recent:
        """His games as his team's `game`-th remaining game reads them (0: the next; None: the
        season's). The next leans on the newest ones (`near_memory`), and the lean halves every
        `near_memory_half_life` games: his last nights say more about tonight than about March. It is
        smaller the more he usually plays, down to nothing at `near_memory_regular` minutes. A
        regular's minutes come back to his usual ones after an odd night, where one off the bench is
        in the rotation or out of it."""
        season = Recent(base=self.base, weight=self.weight, seen=self.seen, here=self.here)
        if game is None or self.near is None:
            return season
        regular = coeffs.near_memory_regular
        his = 1.0 if regular is None else min(max(1.0 - self.usual / regular, 0.0), 1.0)
        return self.near.beside(season, his * 0.5 ** (game / coeffs.near_memory_half_life))

    def slope_at(self, pooled: float) -> float:
        """His slope at a pooled slope of `pooled` (`game_slope`): the season's gives `slope`."""
        if not pooled:
            return 0.0
        slope = pooled * self.shape
        if self.own is not None:
            cov, var = self.own
            slope = (cov + self.ridge * slope) / (var + self.ridge)
        return slope


def role_of(state: PlayerState, coeffs: Coefficients) -> Optional[Role]:
    """None for a player with no game this season."""
    if state.n == 0:
        return None
    season = recent_games(state, coeffs.minutes_half_life)
    near = None
    if coeffs.near_memory is not None and coeffs.near_memory_half_life:
        near = recent_games(state, coeffs.near_memory)
    base, weight = season.base, season.weight
    prior = state.prior.minutes if state.prior is not None else base
    games_here = sum(1 for c in state.current if c)
    if not games_here or not (coeffs.situation_slope or coeffs.near_slope):
        return Role(base=base, weight=weight, seen=0.0, slope=0.0, prior=prior, here=season.here, near=near)
    shape = situation_slope((base * weight + ESTABLISHED_GAMES * prior) / (weight + ESTABLISHED_GAMES), 1.0)
    own = None
    if coeffs.own_slope_ridge and games_here >= 6:
        vs = [v for v, c in zip(state.vacated, state.current) if c]
        ms = [m for m, c in zip(state.minutes, state.current) if c]
        v_mean, m_mean = sum(vs) / len(vs), sum(ms) / len(ms)
        cov = sum((v - v_mean) * (m - m_mean) for v, m in zip(vs, ms))
        var = sum((v - v_mean) ** 2 for v in vs)
        own = (cov, var)
    role = Role(base=base, weight=weight, seen=season.seen, slope=0.0, prior=prior, shape=shape, own=own,
                ridge=coeffs.own_slope_ridge, here=season.here, near=near)
    return replace(role, slope=role.slope_at(coeffs.situation_slope))


def minutes_for(
    role: Optional[Role], state: PlayerState, missing: Optional[float], coeffs: Coefficients,
    game: Optional[int] = None,
) -> float:
    """His minutes in a game where `missing` minutes of the team's other regulars are
    expected to be out (net of the league-wide drift; None for "as in his games so far").
    `game` is which of his team's remaining games it is (0: the next), for the slope that
    fades from the near one (`game_slope`), the projection's weight that grows back from
    the near one (`game_prior_games`) and the memory that lengthens from the near one
    (`Role.recent`); None reads the season's of all three."""
    if role is None:
        return state.prior.minutes if state.prior is not None else 0.0
    slope = role.slope if game is None else role.slope_at(game_slope(coeffs, game))
    recent = role.recent(coeffs, game)
    moved = slope * (missing - recent.seen) if (missing is not None and slope) else 0.0
    k = game_prior_games(coeffs, game)
    return min(max(((recent.base + moved) * recent.weight + k * role.prior) / (recent.weight + k), 0.0), MAX_MINUTES)


def return_depth(minutes: float, missed: int, pre: bool, coeffs: Coefficients) -> float:
    """The share of his minutes a player is short of in his first game back, by the minutes he
    usually plays and the team games he has missed. One missed game costs a starter next to nothing
    and a long absence about a quarter of his night; a player off the bench loses more to either,
    because for him a missed game is as often his coach's choice as an injury. `pre`: he has not
    played this season, and what he is short of does not depend on how many games that is."""
    if not coeffs.return_minutes or missed < 1:
        return 0.0
    if pre:
        return _between(coeffs.return_minutes, coeffs.debut_short, minutes)
    one = _between(coeffs.return_minutes, coeffs.return_one, minutes)
    long = _between(coeffs.return_minutes, coeffs.return_long, minutes)
    return long + (one - long) * 0.5 ** ((missed - 1) / coeffs.return_half_life)


def return_ramp(
    state: PlayerState, role: Optional[Role], chances: Sequence[float], missed: Optional[int], again: float,
    coeffs: Coefficients,
) -> list[float]:
    """The share of his minutes he is expected to be short of in each of his team's remaining games,
    if he plays it, because he is coming back from an absence.

    `missed` is the games he has missed going into the next one (`games_missed`) and `again` the
    share he plays once back (`once_back`). While he is out nobody knows which game is his first
    back, so each game is every return the chances allow, weighed by how likely it is: he comes back
    in that game, after one more missed for every game until then (`return_depth`), or he came back
    in an earlier one and has played some since, each of which leaves `return_fade` of it. A game he
    is less likely to play than a player who is back (a status says so) wears off that much less. A
    player who is back already (`missed` None) has what is left of his latest absence. His first games of
    the season after missing its opening are not one: the minutes he got in them are the role he
    has, and the ones a projection gave him are not. A game he has no chance of playing is nobody's
    first back: it is short of nothing, and he is as far from his usual minutes after it as before.
    """
    if not coeffs.return_minutes:
        return [0.0] * len(chances)
    usual = role.usual if role is not None else (state.prior.minutes if state.prior is not None else 0.0)
    fade = coeffs.debut_fade if state.pre else coeffs.return_fade
    came = owed = 0.0           # the chance he came back in an earlier game, and what he would still be short of
    if missed is None:
        missed, again, came = 0, 1.0, 1.0
        owed = return_depth(usual, state.gap, False, coeffs) * fade ** state.back
    out: list[float] = []
    for i, chance in enumerate(chances):
        depth = return_depth(usual, missed + i, state.pre, coeffs)
        plays_on = again if again * came <= chance else chance / came       # the share he plays of this game once back
        first = min(max(chance - plays_on * came, 0.0), 1.0 - came)
        plays = first + plays_on * came
        short = first * depth + plays_on * owed
        out.append(short / plays if plays > 0.0 else 0.0)
        owed = short * fade + (1.0 - plays_on) * owed
        came += first
    return out


def development_bucket(age: Optional[float]) -> Optional[str]:
    """The in-season development bucket for a player of `age`; None past 24."""
    if age is None:
        return None
    for name, limit in DEVELOPING:
        if age <= limit:
            return name
    return None


def development_of(age: Optional[float], development: Mapping[str, float]) -> float:
    """What `development` (bucket -> growth) multiplies the volumes of a player of `age` by."""
    name = development_bucket(age)
    return 1.0 + float(development.get(name, 0.0)) if name else 1.0


def _with_twos(totals: Mapping[str, float]) -> dict[str, float]:
    out = dict(totals)
    out["fg2m"] = out.get("fgm", 0.0) - out.get("fg3m", 0.0)
    out["fg2a"] = out.get("fga", 0.0) - out.get("fg3a", 0.0)
    return out


def prior_totals(prior: Prior) -> dict[str, float]:
    """The projection as season totals: what the prior weights are counted against.
    A projection that gave no games is counted over a full season: the volume
    rates are per minute either way, and its shooting is not shrunk to nothing."""
    games = max(prior.games if prior.games is not None else SEASON_GAMES, 1.0)
    out = {k: float(prior.per_game.get(k, 0.0)) * games for k in LINE_KEYS}
    out["min"] = prior.minutes * games
    return _with_twos(out)


@dataclass(frozen=True)
class Level:
    """How the league has produced so far this season against its projections: what a projection's
    per-minute volumes (VOLUME_KEYS) and percentages (SHOOTING) are multiplied by to sit at the
    league's level (`league_level`)."""

    as_of: date
    of: Mapping[str, float]

    def share(self, day: date, half_life: float) -> float:
        """How much of the near rates counts in a game on `day`: all of them on the morning's own
        day, half as much every `half_life` days after it."""
        return 0.5 ** (max((day - self.as_of).days, 0) / half_life)


def league_level(morning: Morning, coeffs: Coefficients) -> Optional[Level]:
    """The league's level on the morning; None when the coefficients have no near rates.

    Every projected player's season so far, against what his projection says for the minutes he has
    played, summed over the league: a stat the whole league is short of its projections in is one
    they are high in, whoever they are about. The first nights say little, so the level counts half
    at `near_level_minutes` of play.
    """
    if not coeffs.near_rates_half_life:
        return None
    made = {k: 0.0 for k in (*VOLUME_KEYS, *SHOOTING)}
    said = dict(made)
    minutes = 0.0
    for state in morning.players.values():
        if state.prior is None or not state.n:
            continue
        season, prior = _with_twos(state.totals), prior_totals(state.prior)
        prior_minutes = max(prior["min"], 1.0)
        minutes += season["min"]
        for k in VOLUME_KEYS:
            made[k] += season[k]
            said[k] += season["min"] * prior[k] / prior_minutes
        for name, (hit, tried) in SHOOTING.items():
            made[name] += season[hit]
            said[name] += season[tried] * (prior[hit] + PCT_PAD * LEAGUE_PCT[name]) / (prior[tried] + PCT_PAD)
    counts = minutes / (minutes + coeffs.near_level_minutes) if minutes else 0.0
    return Level(as_of=morning.as_of, of={
        k: 1.0 + counts * (made[k] / said[k] - 1.0) if said[k] > 0 else 1.0 for k in made
    })


def rates_of(state: PlayerState, coeffs: Coefficients, generic: Optional[Mapping[str, float]] = None,
             level: Optional[Level] = None) -> dict[str, float]:
    """His per-minute line at his usual share of the offense: this season's games
    against the projection, a weight per stat. `generic` is the pool's projection
    totals, the prior of a player nothing projects.

    With the league's `level` they are his near rates, what he does now: the projection's part is
    taken at that level, and a young player has the growth of tonight's game (`near_development`)
    instead of the rest of the season's."""
    season = _with_twos(state.totals)
    if state.prior is not None:
        prior = prior_totals(state.prior)
    elif generic is not None:
        prior = dict(generic)
    else:
        prior = season
    prior_minutes = max(prior.get("min", 0.0), 1.0)
    grow = development_of(state.age, coeffs.development if level is None else coeffs.near_development)
    at = level.of if level is not None else {}
    weights = coeffs.prior_weights
    rate: dict[str, float] = {}
    for k in VOLUME_KEYS:
        w = float(weights[k])
        before = w * prior.get(k, 0.0) / prior_minutes * at.get(k, 1.0)
        rate[k] = (season.get(k, 0.0) + before) / (season.get("min", 0.0) + w)
        if k != "tov":
            rate[k] *= grow
    if level is not None:       # each stat has its own level, and a three is still a shot
        rate["fg3a"] = min(rate["fg3a"], rate["fga"])
    fg2a = max(rate["fga"] - rate["fg3a"], 0.0)
    pct: dict[str, float] = {}
    for name, (made, tried) in SHOOTING.items():
        w = float(weights[name])
        before = (prior.get(made, 0.0) + PCT_PAD * LEAGUE_PCT[name]) / (prior.get(tried, 0.0) + PCT_PAD)
        if level is not None:
            before = min(before * at.get(name, 1.0), 1.0)
        pct[name] = (season.get(made, 0.0) + w * before) / (season.get(tried, 0.0) + w)
    fg2m, fg3m, ftm = fg2a * pct["fg2"], rate["fg3a"] * pct["fg3"], rate["fta"] * pct["ft"]
    return {
        "pts": 2.0 * fg2m + 3.0 * fg3m + ftm,
        "reb": rate["reb"], "ast": rate["ast"], "stl": rate["stl"], "blk": rate["blk"], "tov": rate["tov"],
        "fgm": fg2m + fg3m, "fga": rate["fga"], "fg3m": fg3m, "fg3a": rate["fg3a"], "ftm": ftm, "fta": rate["fta"],
    }


def usage_seen(state: PlayerState) -> Optional[float]:
    """Possessions of the team's regulars missing from his games for his current team, a game."""
    here = [u for u, c in zip(state.vacated_usage, state.current) if c]
    return sum(here) / len(here) if here else None


def vacated_seen(state: PlayerState) -> Optional[float]:
    here = [v for v, c in zip(state.vacated, state.current) if c]
    return sum(here) / len(here) if here else None


# ---- the projection ----------------------------------------------------------------------------


@dataclass(frozen=True)
class GameAhead:
    """One remaining game of his team's."""

    day: date
    chance: float               # that he plays it
    minutes: float              # if he does
    usage: float                # his share of the offense against his usual one (1.0: as usual)


@dataclass(frozen=True)
class NearRates:
    """What he does per minute now, and how fast it gives way to the season's."""

    rates: dict[str, float]     # per minute, at his usual share of the offense (`rates_of` at a level)
    half_life: float            # days ahead after which they count half
    level: Level


@dataclass
class LiveProjection:
    player_id: int
    team: Optional[str]
    games: float                                    # games he is expected to play from here
    minutes: float                                  # a game, when he plays
    per_game: dict[str, float]                      # LINE_KEYS, when he plays
    rates: dict[str, float]                         # per minute over the season, at his usual share of the offense
    games_ahead: list[GameAhead] = field(default_factory=list)
    parts: dict = field(default_factory=dict)       # what each part read, for the reasons shown later
    near: Optional[NearRates] = None                # what he does per minute now, when the coefficients have it

    def rates_on(self, day: date) -> dict[str, float]:
        """Per minute in a game on `day`: his near rates on the morning's own day, closing to the
        season's as the days go by."""
        if self.near is None:
            return self.rates
        share = self.near.level.share(day, self.near.half_life)
        return {k: v + share * (self.near.rates[k] - v) for k, v in self.rates.items()}

    def line(self) -> dict[str, float]:
        """The row nba.player_projections stores: LINE_KEYS plus min, per game."""
        out = {k: round(self.per_game.get(k, 0.0), 2) for k in LINE_KEYS}
        out["min"] = round(self.minutes, 2)
        return out

    def game_line(self, game: GameAhead) -> dict[str, float]:
        """His line in one remaining game, if he plays it."""
        rates = self.rates_on(game.day)
        return {
            k: rates[k] * game.minutes * (game.usage if k in USAGE_LINE_KEYS else 1.0)
            for k in LINE_KEYS
        }

    def window(self, start: date, end: date) -> tuple[float, dict[str, float]]:
        """Expected games and stat totals from `start` to `end`, both included."""
        games = 0.0
        totals = {k: 0.0 for k in LINE_KEYS}
        for game in self.games_ahead:
            if start <= game.day <= end:
                games += game.chance
                for k, v in self.game_line(game).items():
                    totals[k] += game.chance * v
        return games, totals

    def timeline(self) -> list[list]:
        """`games_ahead` as runs of alike games: [first day, last day, games, chance,
        minutes, usage]. A regular's second nights are runs of one game, their chance being
        lower; the rest of a healthy player's games on a healthy team are alike."""
        return compress(self.games_ahead)


TIMELINE_CHANCE_STEP = 0.04
TIMELINE_MINUTES_STEP = 0.6
TIMELINE_USAGE_STEP = 0.01


def compress(games: Sequence[GameAhead]) -> list[list]:
    runs: list[list[GameAhead]] = []
    for game in games:
        head = runs[-1][0] if runs else None
        if (
            head is not None
            and abs(game.chance - head.chance) <= TIMELINE_CHANCE_STEP
            and abs(game.minutes - head.minutes) <= TIMELINE_MINUTES_STEP
            and abs(game.usage - head.usage) <= TIMELINE_USAGE_STEP
        ):
            runs[-1].append(game)
        else:
            runs.append([game])
    out: list[list] = []
    for run in runs:
        n = len(run)
        out.append([
            run[0].day.isoformat(), run[-1].day.isoformat(), n,
            round(sum(g.chance for g in run) / n, 3),
            round(sum(g.minutes for g in run) / n, 1),
            round(sum(g.usage for g in run) / n, 3),
        ])
    return out


def expand(timeline: Sequence[Sequence], days: Sequence[date]) -> list[GameAhead]:
    """A stored timeline back onto his team's game days: each day takes the run
    it falls in (the nearest earlier one when the schedule has moved)."""
    runs = [(date.fromisoformat(r[0]), date.fromisoformat(r[1]), float(r[3]), float(r[4]), float(r[5])) for r in timeline]
    out: list[GameAhead] = []
    for day in days:
        chosen = None
        for run in runs:
            if run[0] <= day:
                chosen = run
            if run[0] <= day <= run[1]:
                break
        if chosen is None:
            if not runs:
                continue
            chosen = runs[0]
        out.append(GameAhead(day=day, chance=chosen[2], minutes=chosen[3], usage=chosen[4]))
    return out


@dataclass
class Outlook:
    """What a player's remaining games look like before any minutes are priced:
    the chance he plays each, and the regulars' minutes and possessions expected
    to be missing around him, net of the league-wide drift."""

    chances: list[float]
    missing: list[float]
    missing_usage: list[float]
    short: list[float]          # the share of his minutes he is short of in each, coming back (`return_ramp`)

    @property
    def games(self) -> float:
        return sum(self.chances)

    def average(self, values: Sequence[float]) -> Optional[float]:
        """`values` averaged over the games he is expected to play."""
        total = sum(self.chances)
        if total > 0:
            return sum(c * v for c, v in zip(self.chances, values)) / total
        return sum(values) / len(values) if values else None


def outlooks(
    morning: Morning,
    coeffs: Coefficients,
    known: Optional[Mapping[int, Availability]] = None,
    statuses: Optional[Mapping[int, Status]] = None,
    words: Optional[Mapping[int, Word]] = None,
) -> dict[int, Outlook]:
    """Every player's `Outlook`.

    The drift: the minutes expected to be missing from a team's remaining games
    and the minutes that were missing from its games so far are counted in two
    ways, so across the league they differ a little even when no one's
    situation has changed. That league-wide difference is taken out.

    The minutes are weighed by position as the morning's were (`Morning.positions`), and each
    player's standing verdicts (`statuses`) set the chance of the games they speak for, the injury
    reports' word (`words`) that of a next game none does. The regulars whose minutes may be missing
    are read as regulars, with no lean and no share of their own but a second night's.
    """
    known = known or {}
    statuses = statuses or {}
    words = words or {}
    positions = morning.positions
    # each team's regulars: the chance each misses each remaining game
    team_missing: dict[str, list[float]] = {}
    team_usage: dict[str, list[float]] = {}
    own: dict[int, tuple[list[float], float, float]] = {}
    # each team's regulars in roster order, with the chance each misses each game
    regulars: dict[str, list[tuple[int, list[float], float]]] = {}
    for team, members in morning.rosters.items():
        days = morning.ahead.get(team, [])
        second = second_nights(days, morning.last.get(team))
        total = [0.0] * len(days)
        usage = [0.0] * len(days)
        for m in members:
            him = morning.players[m.player_id]
            out = games_missed(m.streak, m.pre, known.get(m.player_id)) is not None
            night = second_night_share(m.established, 1.0, him.age, out, him.nights, coeffs)
            chances = play_chances(m.streak, m.pre, days, 1.0, coeffs, known.get(m.player_id), morning.as_of,
                                   statuses.get(m.player_id), words.get(m.player_id), second=second, night=night)
            misses = [1.0 - c for c in chances]
            own[m.player_id] = (misses, m.established, m.usage)
            regulars.setdefault(team, []).append((m.player_id, misses, m.established))
            for i, miss in enumerate(misses):
                total[i] += miss * m.established
                usage[i] += miss * m.usage
        team_missing[team], team_usage[team] = total, usage

    raw: dict[int, tuple[list[float], list[float], list[float]]] = {}
    short: dict[int, list[float]] = {}
    for pid, state in morning.players.items():
        days = morning.ahead.get(state.team, []) if state.team else []
        role = role_of(state, coeffs)
        lean, near = play_lean(state, coeffs), role.near if role is not None else None
        share = BenchShare.of(role.base if role is not None else None, near.base if near is not None else None, coeffs)
        second = second_nights(days, morning.last.get(state.team or ""))
        missed = games_missed(state.streak, state.pre, known.get(pid))
        night = second_night_share(role.base if role is not None else None, lean, state.age, missed is not None,
                                   state.nights, coeffs)
        chances = play_chances(state.streak, state.pre, days, lean, coeffs, known.get(pid), morning.as_of,
                               statuses.get(pid), words.get(pid), share, second, night)
        short[pid] = return_ramp(state, role, chances, missed,
                                 once_back(absence_bucket(state.streak, state.pre, known.get(pid)), lean, coeffs, share.at(0)),
                                 coeffs)
        missing = list(team_missing.get(state.team, [0.0] * len(days)))
        usage = list(team_usage.get(state.team, [0.0] * len(days)))
        mine = own.get(pid)
        if mine is not None and len(mine[0]) == len(days):
            missing = [v - miss * mine[1] for v, miss in zip(missing, mine[0])]
            usage = [u - miss * mine[2] for u, miss in zip(usage, mine[0])]
        if positions.lift:
            missing = [0.0] * len(days)
            for teammate, misses, minutes in regulars.get(state.team, ()):
                if teammate == pid or len(misses) != len(days):
                    continue
                w = positions.weight(pid, teammate)
                for i, miss in enumerate(misses):
                    missing[i] += miss * minutes * w
        raw[pid] = (chances, missing, usage)

    # the league-wide drift, over players with a projection and a game for their team
    gaps: list[float] = []
    usage_gaps: list[float] = []
    for pid, (_chances, missing, usage) in raw.items():
        state = morning.players[pid]
        seen, seen_usage = vacated_seen(state), usage_seen(state)
        if state.prior is None or seen is None or not missing:
            continue
        reach = min(len(missing), HORIZON)
        gaps.append(sum(missing[:reach]) / reach - seen)
        usage_gaps.append(sum(usage[:reach]) / reach - seen_usage)
    drift = sum(gaps) / len(gaps) if gaps else 0.0
    drift_usage = sum(usage_gaps) / len(usage_gaps) if usage_gaps else 0.0

    return {
        pid: Outlook(
            chances=chances,
            missing=[v - drift for v in missing],
            missing_usage=[u - drift_usage for u in usage],
            short=short[pid],
        )
        for pid, (chances, missing, usage) in raw.items()
    }


def generic_prior(morning: Morning) -> Optional[dict[str, float]]:
    """The pool's projections summed: the per-minute prior of a player nothing projects."""
    total: dict[str, float] = {}
    for state in morning.players.values():
        if state.prior is None:
            continue
        for k, v in prior_totals(state.prior).items():
            total[k] = total.get(k, 0.0) + v
    return total or None


def usage_factor(state: PlayerState, missing_usage: Optional[float], coeffs: Coefficients) -> float:
    """His share of the offense in a game, against his usual one."""
    seen = usage_seen(state)
    if seen is None or missing_usage is None or not coeffs.usage_slope:
        return 1.0
    return 1.0 + coeffs.usage_slope * (missing_usage - seen)


def noted(game: GameAhead, note: RoleNote, hold: float) -> GameAhead:
    """A remaining game with a note's role part applied as far as it holds in
    it (`hold`, from `live_notes.holds`): the note's minutes and share of the
    offense are targets, so where it holds fully they replace the model's."""
    minutes, usage = game.minutes, game.usage
    if note.minutes is not None:
        minutes = hold * float(note.minutes) + (1.0 - hold) * minutes
    if note.usage is not None:
        usage = hold * float(note.usage) + (1.0 - hold) * usage
    return GameAhead(day=game.day, chance=game.chance, minutes=minutes, usage=usage)


def project_player(
    state: PlayerState,
    outlook: Outlook,
    days: Sequence[date],
    coeffs: Coefficients,
    generic: Optional[Mapping[str, float]] = None,
    note: Optional[RoleNote] = None,
    teammate_chances: Optional[Sequence[float]] = None,
    level: Optional[Level] = None,
) -> LiveProjection:
    """One player's projection. `note` is the role part of his season note in
    force, and `teammate_chances` the chance the teammate it depends on plays
    each of `days` (None when it depends on no one). `level` is the league's on
    the morning (`league_level`): without it every game reads the season's rates."""
    role = role_of(state, coeffs)
    rates = rates_of(state, coeffs, generic)
    ahead = [
        GameAhead(
            day=day, chance=chance,
            minutes=minutes_for(role, state, missing, coeffs, game=i) * (1.0 - short),
            usage=usage_factor(state, missing_usage, coeffs),
        )
        for i, (day, chance, missing, missing_usage, short)
        in enumerate(zip(days, outlook.chances, outlook.missing, outlook.missing_usage, outlook.short))
    ]
    held: list[float] = []
    if note is not None:
        held = holds(note, [g.day for g in ahead], teammate_chances)
        ahead = [noted(game, note, hold) for game, hold in zip(ahead, held)]
    near = None
    if level is not None and coeffs.near_rates_half_life:
        near = NearRates(rates_of(state, coeffs, generic, level), coeffs.near_rates_half_life, level)
    out = LiveProjection(player_id=state.player_id, team=state.team, games=outlook.games, minutes=0.0,
                         per_game={}, rates=rates, games_ahead=ahead, near=near)
    weights = outlook.chances if outlook.games > 0 else [1.0] * len(ahead)
    total = sum(weights)
    if ahead and total > 0:
        out.minutes = sum(w * g.minutes for w, g in zip(weights, ahead)) / total
        out.per_game = {
            k: sum(w * v[k] for w, v in zip(weights, (out.game_line(g) for g in ahead))) / total for k in LINE_KEYS
        }
    else:
        # no game left on the calendar: his line as it stands
        out.minutes = minutes_for(role, state, None, coeffs)
        out.per_game = {k: rates[k] * out.minutes for k in LINE_KEYS}
    seen = vacated_seen(state)
    out.parts = {
        "games_played": state.n,
        "season_minutes": round(state.totals.get("min", 0.0) / state.n, 1) if state.n else None,
        "recent_minutes": round(role.base, 1) if role is not None else None,
        "prior_minutes": round(state.prior.minutes, 1) if state.prior is not None else None,
        "prior_games": (
            round(state.prior.games, 1) if state.prior is not None and state.prior.games is not None else None
        ),
        "missing_so_far": round(seen, 1) if seen is not None else None,
        "missing_ahead": round(outlook.average(outlook.missing) or 0.0, 1) if outlook.missing else None,
        "slope": round(role.slope, 3) if role is not None else None,
        "streak": state.streak,
        "not_yet_played": state.pre,
        "team_games_left": len(days),
    }
    if note is not None:
        last = max((g.day for g, hold in zip(ahead, held) if hold >= 0.5), default=None)
        out.parts["note"] = {
            "id": note.note_id, "kind": note.kind, "minutes": note.minutes, "usage": note.usage,
            "until": note.until_date.isoformat() if note.until_date else None, "depends_on": note.depends_on,
            # his team's games it covers, and the last day it is more likely than not still holding
            "games": round(sum(held), 1), "through": last.isoformat() if last else None,
        }
    return out


def average_line(
    state: PlayerState,
    outlook: Outlook,
    coeffs: Coefficients,
    generic: Optional[Mapping[str, float]] = None,
) -> tuple[float, dict[str, float]]:
    """His minutes and line straight from the outlook's averages: `project_player`'s
    answer whenever no single game's minutes hit a bound and neither the slope, the
    projection's weight nor the rates change with the game (`game_slope`, `game_prior_games`,
    `LiveProjection.rates_on`). The fit reads this one, thousands of times, at the season's
    slope, weight and rates, with nothing off for a player coming back (`return_ramp`); what is
    published and what is scored is `project_player`."""
    minutes = minutes_for(role_of(state, coeffs), state, outlook.average(outlook.missing), coeffs)
    usage = usage_factor(state, outlook.average(outlook.missing_usage), coeffs)
    rates = rates_of(state, coeffs, generic)
    return minutes, {k: rates[k] * minutes * (usage if k in USAGE_LINE_KEYS else 1.0) for k in LINE_KEYS}


def project(
    morning: Morning,
    coeffs: Coefficients,
    known: Optional[Mapping[int, Availability]] = None,
    notes: Optional[Mapping[int, RoleNote]] = None,
    statuses: Optional[Mapping[int, Status]] = None,
    words: Optional[Mapping[int, Word]] = None,
) -> dict[int, LiveProjection]:
    """Every player's live projection for the morning.

    `known` is what is known about absences (the availability feed, and the
    games part of the season's notes); `notes` the role part of each player's
    season note in force (`services.live_notes`); `statuses` each player's
    standing verdicts with the fitted chance behind each, and `words` what the
    injury reports say where none stands. A note that depends on a
    teammate reads that teammate's own chances, so it ends when he is expected
    back. One that names a player on another team depends on nothing.
    """
    looks = outlooks(morning, coeffs, known, statuses, words)
    generic = generic_prior(morning)
    level = league_level(morning, coeffs)
    notes = notes or {}
    out: dict[int, LiveProjection] = {}
    for pid, state in morning.players.items():
        days = morning.ahead.get(state.team, []) if state.team else []
        note = notes.get(pid)
        teammate = morning.players.get(note.depends_on) if (note is not None and note.depends_on is not None) else None
        waits_on = looks[teammate.player_id].chances if (teammate is not None and teammate.team == state.team) else None
        out[pid] = project_player(state, looks[pid], days, coeffs, generic, note=note, teammate_chances=waits_on, level=level)
        info = (known or {}).get(pid)
        if info is not None:
            out[pid].parts["known"] = {
                "out_next": info.out_next, "out_for_season": info.out_for_season,
                "return_date": info.return_date.isoformat() if info.return_date else None,
            }
    return out
