"""
The facts of a season as the engine's stand-in reads them off the test database (`tests.engine_standin`).

The engine makes its own reads, and its rules (which verdict speaks for which game, when a note is
spent, whose team a traded player is on) are tested where they are written, in features. This is a
plain reading of the same tables, for tests of what this platform does with an answer: the newest
"out" of the last two days is an absence, and a note is spent by a game on a later day than the one
it was written on. Never bring a finer rule here; a test that needs one belongs in features.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from typing import Mapping, Optional

from cv_core.db.models.nba import (
    Game,
    PlayerAvailability,
    PlayerGameStats,
    PlayerProfile,
    PlayerProjection,
    ProjectionAdjustment,
)
from cv_core.db.models.nba.projection_adjustments import SCOPE_ANALYST, SCOPE_SEASON
from services.facts.readiness import REGULAR_SEASON_PREFIX
from services.facts.projection_notes import eastern
from services.facts.projection_shapes import LINE_KEYS

IN_FORCE, REVIEW_DUE, ENDED = "in_force", "review_due", "ended"


@dataclass(frozen=True)
class Line:
    """One player's game."""

    player_id: int
    team: str
    game_id: str
    game_date: date
    minutes: float
    stats: Mapping[str, float]


@dataclass(frozen=True)
class Prior:
    """What was projected for him before the season, a game."""

    minutes: float
    per_game: Mapping[str, float]


@dataclass(frozen=True)
class Absence:
    """What is known of an absence beyond the box scores."""

    out_next: bool = False
    return_date: Optional[date] = None
    out_for_season: bool = False


@dataclass(frozen=True)
class Note:
    """A live note, or one sent to be tried."""

    id: int
    player_id: int
    written: date
    review_date: date
    kind: str = "other"
    minutes: Optional[float] = None
    usage: Optional[float] = None
    out_for_season: bool = False
    return_date: Optional[date] = None
    until_date: Optional[date] = None
    depends_on: Optional[int] = None


@dataclass(frozen=True)
class Standing:
    """What of a note still holds, and why the rest does not."""

    state: str
    games: bool = False
    role: bool = False
    reasons: tuple[str, ...] = ()


@dataclass
class Facts:
    """A season on one morning."""

    season: str
    as_of: date
    lines: list[Line] = field(default_factory=list)
    ahead: dict[str, list[date]] = field(default_factory=dict)
    priors: dict[int, Prior] = field(default_factory=dict)
    prior_source: Optional[str] = None
    teams: dict[int, str] = field(default_factory=dict)
    told: dict[int, Absence] = field(default_factory=dict)          # by the feed and the preseason adjustments
    notes: dict[int, Note] = field(default_factory=dict)

    @property
    def last_played(self) -> dict[int, date]:
        return {line.player_id: line.game_date for line in self.lines}

    @property
    def standings(self) -> dict[int, Standing]:
        return {pid: stands(note, self.as_of, self.last_played) for pid, note in self.notes.items()}

    @property
    def known(self) -> dict[int, Absence]:
        """What was told, with what the notes say of a player's own games over it."""
        said = {
            pid: Absence(self.told.get(pid, Absence()).out_next, note.return_date, note.out_for_season)
            for pid, note in self.notes.items() if self.standings[pid].games
        }
        return {**self.told, **said}

    def on(self, notes: Mapping[int, Note]) -> Facts:
        """The same season with these notes in place of its own."""
        return replace(self, notes=dict(notes))


def stands(note: Note, as_of: date, last_played: Mapping[int, date]) -> Standing:
    if as_of > note.review_date:
        return Standing(REVIEW_DUE, reasons=(f"due to be read again since {note.review_date.isoformat()}",))
    reasons = []

    def since(pid: Optional[int], who: str) -> bool:
        day = last_played.get(pid) if pid is not None else None
        if day is None or day <= note.written:
            return False
        reasons.append(f"{who} played on {day.isoformat()}")
        return True

    has_games = note.return_date is not None or note.out_for_season
    has_role = note.minutes is not None or note.usage is not None
    games = has_games and not since(note.player_id, "he")
    role = has_role and not since(note.depends_on, "the teammate it depended on")
    if role and note.until_date is not None and as_of > note.until_date:
        role = False
        reasons.append(f"it ran through {note.until_date.isoformat()}")
    return Standing(IN_FORCE if games or role else ENDED, games, role, tuple(reasons))


def _notes(season: str, scope: str) -> dict[int, Note]:
    return {
        r.player_id: Note(
            id=r.id, player_id=r.player_id, kind=r.kind, written=eastern(r.created_at).date(), review_date=r.review_date,
            minutes=float(r.minutes) if r.minutes is not None else None,
            usage=float(r.usage) if r.usage is not None else None, out_for_season=r.games == 0,
            return_date=r.return_date, until_date=r.until_date, depends_on=r.depends_on_player_id,
        )
        for r in ProjectionAdjustment.active_for(season, scope)
    }


def analyst_notes(season: str) -> dict[int, Note]:
    return _notes(season, SCOPE_ANALYST)


def sent_note(player_id: int, sent: dict) -> Note:
    """A note as a question carries it (`TriedNote`)."""
    def day(key: str) -> Optional[date]:
        return date.fromisoformat(sent[key]) if sent.get(key) else None

    return Note(
        id=0, player_id=player_id, written=datetime.fromisoformat(sent["written"]).date(),
        review_date=date.fromisoformat(sent["review_date"]), minutes=sent.get("minutes"), usage=sent.get("usage"),
        out_for_season=bool(sent.get("out_for_season")), return_date=day("return_date"), until_date=day("until_date"),
        depends_on=sent.get("depends_on"),
    )


def _lines(season: str, through: date) -> list[Line]:
    G = PlayerGameStats
    rows = G.select(G.player, G.team, G.game, G.game_date, G.min, *[getattr(G, k) for k in LINE_KEYS]).where(
        (G.season == season) & (G.season_type == "regular") & (G.game_date <= through) & G.game.is_null(False)
    ).order_by(G.game_date, G.game).tuples()
    return [Line(pid, team, game, day, float(minutes or 0), {k: float(v or 0) for k, v in zip(LINE_KEYS, stats)})
            for pid, team, game, day, minutes, *stats in rows]


def _ahead(season: str, as_of: date) -> dict[str, list[date]]:
    out: dict[str, list[date]] = {}
    for day, *teams in Game.select(Game.game_date, Game.home_team, Game.away_team).where(
            (Game.season == season) & (Game.game_date >= as_of) & Game.game_id.startswith(REGULAR_SEASON_PREFIX)
    ).order_by(Game.game_date).tuples():
        for team in teams:
            out.setdefault(team, []).append(day)
    return out


def _priors(season: str) -> tuple[Optional[str], dict[int, Prior]]:
    for source in ("cv", "espn"):
        found = {r.player_id: Prior(float(r.min), {k: float(getattr(r, k) or 0) for k in LINE_KEYS})
                 for r in PlayerProjection.latest_for_season(season, source=source) if r.min}
        if found:
            return source, found
    return None, {}


def _told(season: str, as_of: date, played: Mapping[int, date]) -> dict[int, Absence]:
    A = PlayerAvailability
    newest = {pid: (verdict, back) for pid, verdict, back in A.select(A.player, A.verdict, A.expected_return).where(
        A.game_date.between(as_of - timedelta(days=2), as_of)).order_by(A.game_date).tuples()}
    told = {pid: Absence(out_next=True, return_date=back if back and back >= as_of else None)
            for pid, (verdict, back) in newest.items() if verdict == "out"}
    for adjustment in ProjectionAdjustment.active_for(season):
        if adjustment.games == 0 and adjustment.player_id not in played:
            told[adjustment.player_id] = replace(told.get(adjustment.player_id, Absence()), out_for_season=True)
    return told


def load_facts(season: str, as_of: date) -> Facts:
    """The season on the morning of `as_of`, with the notes written by hand."""
    lines = _lines(season, as_of)
    played = {line.player_id: line.game_date for line in lines}
    source, priors = _priors(season)
    profiles = {pid: team for pid, team in PlayerProfile.select(PlayerProfile.player, PlayerProfile.team).tuples() if team}
    return Facts(
        season=season, as_of=as_of, lines=lines, ahead=_ahead(season, as_of), priors=priors, prior_source=source,
        teams={**{line.player_id: line.team for line in lines}, **profiles}, told=_told(season, as_of, played),
        notes=_notes(season, SCOPE_SEASON),
    )
