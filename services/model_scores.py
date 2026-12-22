"""
How the pricing model's stored lines did, night by night (nba.model_scores).

Every morning of the season this platform stores each player's live projection
(nba.player_projections, source `cv_live`), and that row prices any day he has
left. Once a night's box scores are in, the `model_score` pipeline
(pipelines/model_score.py) has the pricing engine score those rows against what
happened, and stores what it answers: one row per night for the lines of its
own morning (`days_ahead` 0), and one each for the lines stored a week and four
weeks before it.

What is stored is sums, so any stretch of nights is read by adding rows up.
This module is that reading, for the dashboard's Model page and for the alert:

    miss      how far off a line is, on average, whichever way
    lean      how far it runs high (over 0) or low, on average: the part of a
              miss that does not cancel out
    noise     how far a lean could be off by luck alone (one standard error).
              Players of one night share its luck (a blowout, a slow slate), so
              it is read off how much whole nights differ, not single lines
    typical   the same with big misses counting for more (the root of the average
              square), for setting two kinds of line side by side (`typical`)
    chance    how often he was said to play against how often he did

One night says next to nothing: about 150 lines land some 1.1 points either
side of the truth by luck, as far as the model has ever leaned. So what the
page calls out, and what sends an alert, is only what has lasted
(`findings`): over `FINDING_DAYS` days, clear of the noise and large enough to
matter. A finding is new when no night of the two weeks before had it.

Blocking DB: call the builders through `run_in_db_thread`.
"""

from __future__ import annotations

import math
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

from peewee import fn

from core.settings import settings
from db.models.nba import ModelScore, NightPrice, Player
from schemas.model_scores import (
    ModelAgainstAverage,
    ModelChance,
    ModelChanceBin,
    ModelFinding,
    ModelGroup,
    ModelMeasure,
    ModelNight,
    ModelNightDetail,
    ModelNightPlayer,
    ModelPrice,
    ModelScorecard,
)

# The mornings a night is judged on: its own, a week before, four weeks before
DAYS_AHEAD = (0, 7, 28)

# What the page calls out, and what alerts: over this many days, from this many nights,
FINDING_DAYS = 28
FINDING_NIGHTS = 10
# clear of the noise by this many times over, and at least this large
FINDING_CLEAR = 3.0
FINDING_POINTS = 0.5
FINDING_MINUTES = 0.5
FINDING_CHANCE = 0.04
FINDING_CHANCE_PLAYERS = 150
# A finding none of the windows ending in these days had is a new one
FINDING_QUIET_DAYS = 14
# A lean the page marks as more than luck
CLEAR = 2.0


# ------------------------------- the sums, as the engine answers them ------------------------------- #


def _whole(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError("not a count")
    return value


def _number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError("not a number")
    return float(value)


@dataclass(frozen=True)
class Miss:
    """A measure summed over `n` lines: what was said, what happened, how far off each was, and
    the square of that."""

    n: int = 0
    said: float = 0.0
    had: float = 0.0
    off: float = 0.0
    squared: float = 0.0

    @classmethod
    def of(cls, data: Mapping[str, Any]) -> "Miss":
        return cls(_whole(data["n"]), _number(data["said"]), _number(data["had"]), _number(data["off"]),
                   _number(data["squared"]))


@dataclass(frozen=True)
class Odds:
    """The chance to play summed over `n` players: what was said, and how many played."""

    n: int = 0
    said: float = 0.0
    played: int = 0
    squared: float = 0.0

    @classmethod
    def of(cls, data: Mapping[str, Any]) -> "Odds":
        return cls(_whole(data["n"]), _number(data["said"]), _whole(data["played"]), _number(data["squared"]))


@dataclass(frozen=True)
class Score:
    """One night's sums."""

    points: Miss
    minutes: Miss
    at_his_minutes: Miss
    stats: dict[str, Miss]
    against: dict[str, tuple[Miss, Miss]]               # measure -> (the line, his season's average)
    chance: Odds
    bins: tuple[tuple[float, Odds], ...]                # (from what chance, ...)
    groups: dict[tuple[str, str], tuple[Miss, Miss, Odds]]      # (by, key) -> points, minutes, chance

    @classmethod
    def of(cls, data: Mapping[str, Any]) -> "Score":
        """Raises on anything that is not a night's sums."""
        return cls(
            points=Miss.of(data["points"]),
            minutes=Miss.of(data["minutes"]),
            at_his_minutes=Miss.of(data["points_at_his_minutes"]),
            stats={key: Miss.of(miss) for key, miss in data["stats"].items()},
            against={key: (Miss.of(both["said"]), Miss.of(both["average"]))
                     for key, both in data["against_average"].items()},
            chance=Odds.of(data["chance"]),
            bins=tuple((_number(b["from"]), Odds.of(b)) for b in data["chance_bins"]),
            groups={(g["by"], g["key"]): (Miss.of(g["points"]), Miss.of(g["minutes"]), Odds.of(g["chance"]))
                    for g in data["groups"]},
        )


@dataclass(frozen=True)
class Night:
    game_date: date
    version: str
    players: int
    played: int
    score: Score
    scored_at: Optional[datetime] = field(default=None, compare=False)


# ------------------------------- nights added up (pure) ------------------------------- #


@dataclass(frozen=True)
class Lean:
    """Nights of one measure added up. `noise` is None with fewer than two nights to tell it by."""

    n: int
    said: float
    had: float
    lean: float
    noise: Optional[float]

    def clear(self, times: float = CLEAR) -> bool:
        return bool(self.noise is not None and self.lean and abs(self.lean) >= times * self.noise)


def lean_of(nights: Iterable[tuple[int, float, float]]) -> Optional[Lean]:
    """(lines, said, happened) of each night, as averages a line. The noise is the standard error
    of that average when nights, not lines, are what is drawn: how far each night's total is from
    what the average would give it."""
    counted = [(n, said, had) for n, said, had in nights if n]
    total = sum(n for n, _said, _had in counted)
    if not total:
        return None
    said, had = sum(s for _n, s, _h in counted), sum(h for _n, _s, h in counted)
    lean = (said - had) / total
    noise = None
    if len(counted) > 1:
        spread = sum((s - h - lean * n) ** 2 for n, s, h in counted)
        noise = math.sqrt(spread * len(counted) / (len(counted) - 1)) / total
    return Lean(total, said / total, had / total, lean, noise)


def miss_lean(misses: Iterable[Miss]) -> Optional[Lean]:
    return lean_of((m.n, m.said, m.had) for m in misses)


def odds_lean(odds: Iterable[Odds]) -> Optional[Lean]:
    return lean_of((o.n, o.said, float(o.played)) for o in odds)


def typical(misses: Sequence[Miss]) -> float:
    """The root of the average squared miss: what says which of two lines is closer. The plain
    average miss does not, because a player's nights are lopsided (a few big ones): a line that
    runs low sits nearer to most of them and scores better on it for running low. A season's
    average does (0.6 points low, 2026-27)."""
    return math.sqrt(sum(m.squared for m in misses) / sum(m.n for m in misses))


def measure(key: str, misses: Sequence[Miss]) -> Optional[ModelMeasure]:
    found = miss_lean(misses)
    if found is None:
        return None
    return ModelMeasure(
        key=key, lines=found.n, said=found.said, had=found.had,
        miss=sum(m.off for m in misses) / found.n, lean=found.lean, noise=found.noise, clear=found.clear(),
    )


def chance_of(odds: Sequence[Odds]) -> Optional[ModelChance]:
    found = odds_lean(odds)
    if found is None:
        return None
    return ModelChance(
        players=found.n, said=found.said, played=found.had, lean=found.lean, noise=found.noise,
        clear=found.clear(), brier=sum(o.squared for o in odds) / found.n,
    )


def chance_bins(nights: Sequence[Night]) -> list[ModelChanceBin]:
    """How often players said to play this often did, the surest first."""
    by_bin: dict[float, list[Odds]] = defaultdict(list)
    for night in nights:
        for start, odds in night.score.bins:
            by_bin[start].append(odds)
    starts = sorted(by_bin)
    out = []
    for start, end in zip(starts, [*starts[1:], 1.0]):
        found = odds_lean(by_bin[start])
        if found is not None:
            out.append(ModelChanceBin(from_chance=start, to_chance=end, players=found.n, said=found.said,
                                      played=found.had, noise=found.noise, clear=found.clear()))
    return out[::-1]


def groups_of(nights: Sequence[Night]) -> list[ModelGroup]:
    """The groups in the engine's order. One nobody was in is left out."""
    seen: dict[tuple[str, str], list[tuple[Miss, Miss, Odds]]] = {}
    for night in nights:
        for of, sums in night.score.groups.items():
            seen.setdefault(of, []).append(sums)
    out = []
    for (by, key), sums in seen.items():
        chance = chance_of([odds for _p, _m, odds in sums])
        if chance is not None:
            out.append(ModelGroup(by=by, key=key, points=measure("points", [p for p, _m, _o in sums]),
                                  minutes=measure("minutes", [m for _p, m, _o in sums]), chance=chance))
    return out


def against_average(key: str, nights: Sequence[Night]) -> Optional[ModelAgainstAverage]:
    """The lines beside each player's average so far, over the same players."""
    sides = [night.score.against[key] for night in nights if key in night.score.against]
    said, average = ([side[which] for side in sides] for which in (0, 1))
    lines, averages = miss_lean(said), miss_lean(average)
    if lines is None or averages is None:
        return None
    return ModelAgainstAverage(key=key, lines=lines.n, typical=typical(said), average_typical=typical(average),
                               lean=lines.lean, average_lean=averages.lean)


def window(nights: Sequence[Night], until: date, days: Optional[int]) -> list[Night]:
    """The nights of the `days` days through `until` (None: every one through it)."""
    since = until - timedelta(days=days - 1) if days else date.min
    return [night for night in nights if since <= night.game_date <= until]


# ------------------------------- what has lasted (pure) ------------------------------- #


_DAILY_REFIT = re.compile(r"status-\d+")


def _weights(night: Night) -> list[str]:
    """What the lines were built with, by name, less the table of chances by status: that one is
    refitted every morning, so its number only says the day changed."""
    return [part for part in night.version.split("+") if part and not _DAILY_REFIT.fullmatch(part)]


def new_weights(before: Optional[Night], night: Night) -> Optional[list[str]]:
    """The weights this night's lines came from that the night before's did not. None when they are
    the same ones, empty when some were only taken out."""
    if before is None or set(_weights(before)) == set(_weights(night)):
        return None
    return [part for part in _weights(night) if part not in _weights(before)]


def since_new_weights(nights: Sequence[Night]) -> list[Night]:
    """The nights from the newest change of weights on, or none when all of these had the same."""
    for i in range(len(nights) - 1, 0, -1):
        if new_weights(nights[i - 1], nights[i]) is not None:
            return list(nights[i:])
    return []


def _percent(share: float) -> str:
    return f"{share * 100:.0f}%"


def _way(lean: float) -> str:
    return "high" if lean > 0 else "low"


def _since(nights: Sequence[Night]) -> str:
    """How the sentence on what the newest weights did begins."""
    first = nights[0].game_date
    return f" Since the weights changed on {first:%b} {first.day} ({len(nights)} night{'s' if len(nights) > 1 else ''})"


def findings(nights: Sequence[Night], until: Optional[date] = None) -> list[ModelFinding]:
    """What the `FINDING_DAYS` days through `until` (the newest night) say is wrong with the model:
    leans that are large, and clear of the noise. Nothing from fewer than `FINDING_NIGHTS` nights.
    Weights that changed on the way may have fixed it, and too few nights since to be sure: a
    finding stays until four weeks no longer show it, and says how the nights since did."""
    if not nights:
        return []
    recent = window(nights, until or nights[-1].game_date, FINDING_DAYS)
    if len(recent) < FINDING_NIGHTS:
        return []
    newest = since_new_weights(recent)
    out: list[ModelFinding] = []

    def leans(key: str, read: Callable[[Night], Miss], at_least: float, title: str) -> None:
        found = miss_lean(map(read, recent))
        if found is None or abs(found.lean) < at_least or not found.clear(FINDING_CLEAR):
            return
        way, now = _way(found.lean), miss_lean(map(read, newest))
        detail = (f"{found.n:,} lines over {len(recent)} nights said {found.said:.1f} and came to {found.had:.1f}, "
                  f"on average. Luck alone moves that by about {found.noise:.1f}.")
        if now is not None:
            give = f", give or take {now.noise:.1f}" if now.noise is not None else ""
            detail += f"{_since(newest)} they ran {abs(now.lean):.1f} {_way(now.lean)}{give}."
        out.append(ModelFinding(key=f"{key}_{way}", title=title.format(size=f"{abs(found.lean):.1f}", way=way),
                                detail=detail))

    leans("points", lambda n: n.score.points, FINDING_POINTS, "Lines ran {size} points {way}")
    leans("minutes", lambda n: n.score.minutes, FINDING_MINUTES, "Minutes ran {size} {way}")

    off = [b for b in chance_bins(recent)
           if b.players >= FINDING_CHANCE_PLAYERS and abs(b.said - b.played) >= FINDING_CHANCE
           and b.noise is not None and abs(b.said - b.played) >= FINDING_CLEAR * b.noise]
    if off:
        worst = max(off, key=lambda b: b.players * abs(b.said - b.played))
        others = len(off) - 1
        now = next((b for b in chance_bins(newest) if b.from_chance == worst.from_chance), None)
        out.append(ModelFinding(
            key="chance",
            title=f"Players given a {_percent(worst.said)} chance to play played {_percent(worst.played)} of the time",
            detail=f"{worst.players:,} players said to be between {_percent(worst.from_chance)} and "
                   f"{_percent(worst.to_chance)}, over {len(recent)} nights."
                   + (f" {others} other {'range is' if others == 1 else 'ranges are'} off as well." if others else "")
                   + (f"{_since(newest)} {_percent(now.played)} did." if now else ""),
        ))

    beside = against_average("points", recent)
    if beside is not None and beside.typical >= beside.average_typical:
        out.append(ModelFinding(
            key="average",
            title="The lines are no closer than a plain season average",
            detail=f"Over {len(recent)} nights a line's typical miss was {beside.typical:.2f} points, and that of "
                   f"each player's own average so far {beside.average_typical:.2f}.",
        ))
    return out


def new_findings(nights: Sequence[Night]) -> list[ModelFinding]:
    """The newest night's findings that no window ending in the `FINDING_QUIET_DAYS` before it had:
    one that comes and goes at the edge of the noise is not news each time."""
    now = findings(nights)
    if not now:
        return []
    newest = nights[-1].game_date
    before = {found.key for night in nights[:-1] if night.game_date >= newest - timedelta(days=FINDING_QUIET_DAYS)
              for found in findings(nights, night.game_date)}
    return [found for found in now if found.key not in before]


# ------------------------------- the page ------------------------------- #


def scorecard(nights: Sequence[Night], tonight: Sequence[Night], season: str, days: Optional[int], days_ahead: int,
              now: datetime) -> ModelScorecard:
    """The Model page: `nights` of one `days_ahead`, the last `days` of them read. The findings are
    always read off `tonight`, the lines of each night's own morning."""
    found = findings(tonight)
    if not nights:
        return ModelScorecard(available=False, season=season, days=days, days_ahead=days_ahead, generated_at=now,
                              findings=found, finding_days=FINDING_DAYS)
    until = nights[-1].game_date
    shown = window(nights, until, days)
    by_night = []
    before = dict(zip((night.game_date for night in nights[1:]), nights))
    for night in shown:
        points, minutes = night.score.points, night.score.minutes
        trailing = miss_lean(n.score.points for n in window(nights, night.game_date, FINDING_DAYS))
        by_night.append(ModelNight(
            game_date=night.game_date, version=night.version, lines=points.n,
            points_miss=points.off / points.n if points.n else None,
            points_lean=(points.said - points.had) / points.n if points.n else None,
            minutes_lean=(minutes.said - minutes.had) / minutes.n if minutes.n else None,
            trailing_lean=trailing.lean if trailing else None,
            new_weights=new_weights(before.get(night.game_date), night),
        ))
    stats = {key for night in shown for key in night.score.stats}
    order = [key for key in shown[-1].score.stats] + sorted(stats - set(shown[-1].score.stats))
    return ModelScorecard(
        available=True, season=season, days=days, days_ahead=days_ahead, generated_at=now,
        since=shown[0].game_date, until=until, nights=len(shown),
        players=sum(night.players for night in shown), played=sum(night.played for night in shown),
        version=nights[-1].version, scored_at=max((n.scored_at for n in nights if n.scored_at), default=None),
        points=measure("points", [n.score.points for n in shown]),
        minutes=measure("minutes", [n.score.minutes for n in shown]),
        points_at_his_minutes=measure("points_at_his_minutes", [n.score.at_his_minutes for n in shown]),
        stats=[m for key in order
               if (m := measure(key, [n.score.stats[key] for n in shown if key in n.score.stats])) is not None],
        against_average=[m for key in ("points", "minutes") if (m := against_average(key, shown)) is not None],
        chance=chance_of([n.score.chance for n in shown]),
        chance_bins=chance_bins(shown),
        groups=groups_of(shown),
        by_night=by_night,
        findings=found,
        finding_days=FINDING_DAYS,
    )


# ------------------------------- the reads ------------------------------- #


def stored_nights(season: str, days_ahead: int = 0) -> list[Night]:
    """Every scored night of the season, oldest first."""
    M = ModelScore
    return [
        Night(game_date, version, players, played, Score.of(score), scored_at)
        for game_date, version, players, played, score, scored_at
        in M.select(M.game_date, M.version, M.players, M.played, M.score, M.updated_at)
        .where((M.season == season) & (M.days_ahead == days_ahead)).order_by(M.game_date).tuples()
    ]


def build_scorecard(
    days: Optional[int] = FINDING_DAYS, days_ahead: int = 0, now: Optional[datetime] = None,
) -> ModelScorecard:
    """The last `days` days of scored nights (None: the season), on the lines stored `days_ahead`
    days before each."""
    season = settings.nba_season
    tonight = stored_nights(season)
    nights = tonight if days_ahead == 0 else stored_nights(season, days_ahead)
    return scorecard(nights, tonight, season, days, days_ahead, now or datetime.now(timezone.utc))


def build_night(game_date: date) -> Optional[ModelNightDetail]:
    """Every player of one night, said against had, the widest miss first (of the last price before
    his game); those who sat last, the surest to play first. None for a night that was not scored."""
    M = ModelScore
    night = M.get_or_none((M.game_date == game_date) & (M.days_ahead == 0))
    if night is None:
        return None
    before, after = (
        M.select(fn.MAX(M.game_date).filter(M.game_date < game_date),
                 fn.MIN(M.game_date).filter(M.game_date > game_date))
        .where((M.season == night.season) & (M.days_ahead == 0)).tuples().get()
    )
    said = night.nights or []
    ids = [player["player_id"] for player in said]
    names = dict(Player.select(Player.id, Player.name).where(Player.id.in_(ids)).tuples()) if ids else {}
    kept = NightPrice.of(game_date)
    players = [
        ModelNightPlayer(
            name=names.get(p["player_id"], str(p["player_id"])),
            prices=[ModelPrice(at=price.priced_at, chance=price.chance, minutes=price.minutes, points=price.points)
                    for price in kept.get(p["player_id"], ())]
            or [ModelPrice(at=None, chance=p["chance"], minutes=p["minutes"], points=p["points"])],
            **p,
        )
        for p in said
    ]

    def order(player: ModelNightPlayer) -> tuple:
        last = player.prices[-1]
        sat = player.had_points is None
        return sat, -last.chance if sat else -abs(last.points - player.had_points), player.name

    players.sort(key=order)
    return ModelNightDetail(game_date=game_date, version=night.version, previous=before, next=after, players=players)
