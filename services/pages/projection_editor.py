"""
The projections editor's read model, and the two things it does to the
curated layer.

For every projected player the page shows four lines side by side — the
statistical line, ESPN's, the blend, and the final line with his adjustment
applied — next to where the final line ranks in standard points and standard
9-cat, and where ESPN ranks him. Editing an adjustment previews the final line
and the rank move before anything is saved; saving writes a new version and
republishes the projection.

In season the page also shows, for each of them, the live projection's line
as stored this morning and his season note (services.facts.projection_notes).

Three kinds of work, kept apart so each runs where it should:

- `load_state` reads the database, once (the caller runs it on a DB thread);
- `breakdowns` asks the pricing engine for the lines (step 6b of "Facts in
  Python, processing in Rust": the model is the engine's, and this platform
  sends it the inputs it read). There is no Python answer behind it: when
  the engine can't be asked it raises `ProjectionUnavailable`, and the page
  says so;
- `build_view` and `build_preview` are pure;
- the ranks come from the features service's valuation
  (`services.clients.valuation_client`). A page without ranks is still a page.

The lines sent for valuation are rounded exactly as cv-projection stores them,
so the rank shown for a saved state is the rank a draft room shows.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Mapping, Optional

from typestry import features

from cv_core.db.models.nba import DraftMarket, Player, PlayerProjection, ProjectionAdjustment
from cv_core.db.models.nba.projection_adjustments import ADJUSTMENT_KINDS
from schemas.projections import (
    AdjustmentChange,
    AdjustmentEntry,
    PreviewSide,
    ProjectionLine,
    ProjectionPreview,
    ProjectionRow,
    ProjectionsData,
    StandardLeague,
    StandardRanks,
)
from services.facts import projection_notes as notes
from services.clients.engine_client import EngineClient
from services.facts.projection_inputs import ProjectionInputs, load_inputs
from services.facts.projection_shapes import LINE_KEYS, Adjustment, Breakdown, EspnLine, Projection, team_games_after
from services.clients.valuation_client import Valuation

# How far a stored stat may sit from the computed one and still be "the same
# line": the table keeps two decimals.
PUBLISHED_TOLERANCE = 0.006


@dataclass
class EditorState:
    """Everything the editor reads from the database, fully materialized."""

    inputs: ProjectionInputs
    players: dict[int, tuple[str, Optional[str]]] = field(default_factory=dict)     # id -> (name, position)
    # id -> ESPN's (points-board rank, category-board rank), latest market snapshot
    market: dict[int, tuple[Optional[int], Optional[int]]] = field(default_factory=dict)
    published_as_of: Optional[date] = None
    # id -> (the stored cv line, projected games) of the latest published snapshot
    published: dict[int, tuple[dict[str, float], Optional[int]]] = field(default_factory=dict)
    # In season: the live projection's newest snapshot, and each player's live season note
    live_as_of: Optional[date] = None
    live: dict[int, ProjectionLine] = field(default_factory=dict)
    notes: dict[int, AdjustmentEntry] = field(default_factory=dict)


def load_state(season: str, engine: EngineClient) -> EditorState:
    """One trip to the database for the editor. Run it on a DB thread."""
    inputs = load_inputs(season)

    wanted = set(inputs.roster)
    players: dict[int, tuple[str, Optional[str]]] = {}
    if wanted:
        for rec in Player.select(Player.id, Player.name, Player.position).where(Player.id.in_(list(wanted))):
            players[rec.id] = (rec.name, rec.position)

    market = {
        rec.player_id: (
            int(rec.overall_rank) if rec.overall_rank is not None else None,
            int(rec.roto_rank) if rec.roto_rank is not None else None,
        )
        for rec in DraftMarket.latest_for_season(season)
    }

    published_rows = list(PlayerProjection.latest_for_season(season, source="cv"))
    published = {
        rec.player_id: (
            {k: float(getattr(rec, k) or 0) for k in PlayerProjection.STAT_KEYS},
            int(rec.projected_gp) if rec.projected_gp is not None else None,
        )
        for rec in published_rows
    }
    live_as_of, live = notes.load_live(season)
    return EditorState(
        inputs=inputs,
        players=players,
        market=market,
        published_as_of=max((rec.as_of_date for rec in published_rows), default=None),
        published=published,
        live_as_of=live_as_of,
        live=live,
        notes=notes.load_notes(season, notes.today_et(), engine),
    )


# ---- the model, with an edit tried on ------------------------------------------------------


def resolve_change(
    inputs: ProjectionInputs, player_id: int, change: Optional[AdjustmentChange]
) -> Optional[Adjustment]:
    """A requested change as the numbers the model applies, or None for "no
    adjustment". A return date becomes the games his team has left after it,
    exactly as the pipeline resolves a stored one."""
    if change is None or not change.changes_something:
        return None
    games_available = None
    if change.return_date is not None:
        games_available = team_games_after(change.return_date, inputs.per_day, inputs.current.get(player_id))
    return Adjustment(
        id=None,
        minutes=change.minutes,
        games=float(change.games) if change.games is not None else None,
        games_available=float(games_available) if games_available is not None else None,
        usage=change.usage,
        rates=dict(change.rates or {}),
    )


class ProjectionUnavailable(Exception):
    """The pricing engine could not be asked for the lines, and there is no other model."""

    def __init__(self, reason: Optional[str]):
        super().__init__(f"the pricing engine did not answer ({reason})")
        self.reason = reason


def breakdowns(
    inputs: ProjectionInputs,
    override: Optional[tuple[int, Optional[Adjustment]]] = None,
    *,
    engine: EngineClient,
    correlation_id: Optional[str] = None,
) -> list[Breakdown]:
    """Every projected player's lines, worked out by the pricing engine from
    `inputs`. `override` tries one player's adjustment (or, with None, his
    having none) in place of the live one. Blocking: call it off the event
    loop. Raises `ProjectionUnavailable` when the engine can't answer."""
    adjustments = inputs.adjustments
    if override is not None:
        player_id, adjustment = override
        if adjustment is None:
            adjustments.pop(player_id, None)
        else:
            adjustments[player_id] = adjustment
    built = engine.preseason(
        inputs.target, inputs.coeffs, inputs.history, inputs.espn, adjustments, inputs.roster,
        correlation_id=correlation_id,
    )
    if not built.available:
        raise ProjectionUnavailable(built.reason)
    return list(built.breakdowns)


def valuation_players(lines: list[Breakdown], current: Mapping[int, str]) -> list[features.StandardIn]:
    """The pool as the backend is asked to rank it: each final line rounded the
    way cv-projection stores it, so a saved state ranks as the board ranks it."""
    return [
        {
            "player_id": b.player_id,
            "line": b.final.line(),
            "games": int(round(b.final.games)),
            "team": current.get(b.player_id),
            "dd_rate": round(b.final.dd_rate, 4),
            "td_rate": round(b.final.td_rate, 4),
        }
        for b in lines
    ]


# ---- the page ----------------------------------------------------------------------------


def _line(p: Projection) -> ProjectionLine:
    return ProjectionLine(games=round(p.games, 1), **p.line())


def _espn_line(e: Optional[EspnLine]) -> Optional[ProjectionLine]:
    if e is None or not e.minutes:
        return None
    return ProjectionLine(
        games=e.games, min=round(e.minutes, 2),
        **{k: round(float(e.per_game.get(k, 0.0)), 2) for k in LINE_KEYS},
    )


def adjustment_entry(record: ProjectionAdjustment) -> AdjustmentEntry:
    return notes.note_entry(record)


def _ranks(valuation: Valuation, player_id: int) -> StandardRanks:
    rank = valuation.ranks.get(player_id) if valuation.available else None
    if rank is None:
        return StandardRanks()
    return StandardRanks(points=rank["points_rank"], categories=rank["category_rank"])


def unpublished_count(state: EditorState, lines: list[Breakdown]) -> int:
    """Players whose computed line is not the one in the published snapshot:
    edited since, never published, or published and no longer projected."""
    differing = 0
    computed = set()
    for b in lines:
        computed.add(b.player_id)
        stored = state.published.get(b.player_id)
        if stored is None:
            differing += 1
            continue
        stored_line, stored_games = stored
        line = b.final.line()
        same = stored_games == int(round(b.final.games)) and all(
            abs(stored_line.get(k, 0.0) - v) <= PUBLISHED_TOLERANCE for k, v in line.items()
        )
        differing += 0 if same else 1
    return differing + len(set(state.published) - computed)


def build_view(
    state: EditorState, lines: list[Breakdown], valuation: Valuation, now: Optional[datetime] = None
) -> ProjectionsData:
    """The whole page: one row per projected player, best standard-points rank
    first (name order when the backend could not rank them)."""
    inputs = state.inputs
    rows: list[ProjectionRow] = []
    for b in lines:
        name, position = state.players.get(b.player_id, (str(b.player_id), None))
        espn_points, espn_categories = state.market.get(b.player_id, (None, None))
        record = inputs.records.get(b.player_id)
        components = b.final.components
        rows.append(ProjectionRow(
            player_id=b.player_id,
            name=name,
            team=inputs.current.get(b.player_id),
            position=position,
            age=round(components["age"], 1) if components.get("age") is not None else None,
            seasons=list(components.get("seasons") or []),
            espn_weight=components.get("espn_weight"),
            statistical=_line(b.statistical) if b.statistical is not None else None,
            espn=_espn_line(b.espn),
            blended=_line(b.blended),
            final=_line(b.final),
            ranks=_ranks(valuation, b.player_id),
            espn_ranks=StandardRanks(points=espn_points, categories=espn_categories),
            adjustment=adjustment_entry(record) if record is not None else None,
            live=state.live.get(b.player_id),
            note=state.notes.get(b.player_id),
        ))
    rows.sort(key=lambda r: (r.ranks.points is None, r.ranks.points or 0, r.name))

    return ProjectionsData(
        season=inputs.season,
        coefficients_version=inputs.coeffs.version,
        espn_weight=inputs.coeffs.espn_weight,
        espn_as_of=inputs.espn_as_of,
        published_as_of=state.published_as_of,
        unpublished=unpublished_count(state, lines),
        ranks_available=valuation.available,
        ranks_reason=valuation.reason,
        league=(
            StandardLeague(
                league_size=valuation.league_size, rounds=valuation.rounds,
                playoff_weight=valuation.playoff_weight, playoff_weeks=list(valuation.playoff_weeks),
            )
            if valuation.available and valuation.league_size is not None
            and valuation.rounds is not None and valuation.playoff_weight is not None
            else None
        ),
        kinds=list(ADJUSTMENT_KINDS),
        live_as_of=state.live_as_of,
        confidences=notes.confidences(),
        review_days=notes.DEFAULT_REVIEW_DAYS,
        players=rows,
        fetched_at=now or datetime.now(timezone.utc),
    )


def build_preview(
    player_id: int,
    before: list[Breakdown], before_valuation: Valuation,
    after: list[Breakdown], after_valuation: Valuation,
) -> Optional[ProjectionPreview]:
    """One player's line and ranks as they stand and as the edit would leave
    them. None when he is not a projected player."""
    was = next((b for b in before if b.player_id == player_id), None)
    would = next((b for b in after if b.player_id == player_id), None)
    if was is None or would is None:
        return None
    available = before_valuation.available and after_valuation.available
    return ProjectionPreview(
        player_id=player_id,
        before=PreviewSide(final=_line(was.final), ranks=_ranks(before_valuation, player_id)),
        after=PreviewSide(final=_line(would.final), ranks=_ranks(after_valuation, player_id)),
        ranks_available=available,
        ranks_reason=None if available else (before_valuation.reason or after_valuation.reason),
    )


# ---- writes ------------------------------------------------------------------------------


def adjustment_history(player_id: int, season: str, engine: EngineClient) -> list[AdjustmentEntry]:
    """Every version of a player's adjustment and of his season note, newest
    first. The live season note says how it stands today."""
    records = list(
        ProjectionAdjustment.select()
        .where((ProjectionAdjustment.player == player_id) & (ProjectionAdjustment.season == season))
        .order_by(ProjectionAdjustment.id.desc())
    )
    return notes.note_history_entries(records, season, notes.today_et(), engine)


def player_exists(player_id: int) -> bool:
    return Player.select(Player.id).where(Player.id == player_id).exists()
