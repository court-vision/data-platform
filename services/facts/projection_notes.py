"""
The projections editor in season: the note a player carries, the live
projection it feeds, and what the page does with both (the Live rankings plan,
step 3).

In season the board is priced on the live projection (source `cv_live`,
pipelines/live_projection.py), and what a person adds to it is a season note
(a live `scope='season'` row of nba.projection_adjustments): a return date, or
minutes and a share of the offense, each with its own end. Which parts of one
still hold is the pricing engine's to say (features, `engine/src/notes.rs`).
This module is the editor's side of that:

- `load_notes` and `load_live` read what the page shows beside the preseason
  lines: each player's live note with how it stands today, and his line in
  this morning's snapshot;
- `note_fields` turns a save into the row's columns, with the evidence kept as
  it read when the note was written;
- `tried_note` and `preview` are the two ends of the page's preview: the edit
  as the pricing engine is asked about it (services.clients.engine_client, step 6a of
  "Facts in Python, processing in Rust"), and its answer as the page shows it,
  the player as he stands and as the edit would leave him. Nothing is written.
  It prices the line and the games, not a rank: a rank is a place among
  everybody under the board's own rules, and the backend works that out on
  the next read of the board;
- `recent_news` lists the stored items a note can cite.

A save rebuilds the day's live snapshot (the route forces `live_projection`),
so the Draft lab reads the note at once. The day's stored boards
(nba.daily_rankings) are the morning's and stay as they were.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Mapping, Optional, Sequence

from typestry import features

from cv_core.logging import get_correlation_id
from cv_core.nba_calendar import EASTERN
from cv_core.db.models.nba import NewsItem, NewsItemPlayer, Player, PlayerProjection, ProjectionAdjustment
from cv_core.db.models.nba.projection_adjustments import CONFIDENCES, SCOPE_SEASON
from schemas.projections import (
    AdjustmentEntry,
    EvidenceItem,
    LiveSide,
    LiveStretch,
    NoteChange,
    NotePreview,
    NoteSave,
    NoteStanding,
    ProjectionLine,
)
from services.clients.engine_client import EngineClient, TriedNote
from services.facts.projection_shapes import LINE_KEYS
from services.facts.stretches import stretches

LIVE_SOURCE = "cv_live"
# How long a note runs before it must be read again, when the save does not say
DEFAULT_REVIEW_DAYS = 14
# The stored news a note can cite: this far back, this many items
NEWS_DAYS = 21
NEWS_LIMIT = 25


def today_et(now: Optional[datetime] = None) -> date:
    """The Eastern calendar date: the morning the live projection is built for."""
    return (now.astimezone(EASTERN) if now is not None else datetime.now(EASTERN)).date()


def eastern(utc_naive: datetime) -> datetime:
    """A stored UTC timestamp as Eastern wall-clock time."""
    return utc_naive.replace(tzinfo=timezone.utc).astimezone(EASTERN).replace(tzinfo=None)


# ---- how a stored note stands ------------------------------------------------------------


def asked_note(record: ProjectionAdjustment, review_date: Optional[date] = None) -> features.AskedNote:
    """A stored note as the engine is asked how it stands; `review_date`: in place of its own."""
    return {
        "player_id": record.player_id,
        "note": {
            "written": eastern(record.created_at).isoformat(),
            "review_date": (review_date or record.review_date).isoformat(),
            "minutes": float(record.minutes) if record.minutes is not None else None,
            "usage": float(record.usage) if record.usage is not None else None,
            "out_for_season": record.games is not None and int(record.games) == 0,
            "return_date": record.return_date.isoformat() if record.return_date else None,
            "until_date": record.until_date.isoformat() if record.until_date else None,
            "depends_on": record.depends_on_player_id,
        },
    }


def standings_of(records: Sequence[ProjectionAdjustment], season: str, today: date,
                 engine: EngineClient) -> dict[int, features.NoteStanding]:
    """How each of `records`, live season notes, stands today, by its id. Empty when the engine can't be
    asked: the page then shows the notes without it."""
    told = engine.standings(season, today, [asked_note(r) for r in records], correlation_id=get_correlation_id())
    return {r.id: standing for r, standing in zip(records, told.standings)}


# ---- what the page reads -----------------------------------------------------------------


def note_entry(
    record: ProjectionAdjustment,
    *,
    standing: Optional[features.NoteStanding] = None,
    names: Optional[Mapping[int, str]] = None,
) -> AdjustmentEntry:
    """One stored row, of either scope, as the page shows it."""
    state = "retired" if record.retired_at is not None else (
        "superseded" if record.superseded_by_id is not None else "live"
    )
    teammate = record.depends_on_player_id
    return AdjustmentEntry(
        id=record.id,
        scope=record.scope,
        kind=record.kind,
        minutes=float(record.minutes) if record.minutes is not None else None,
        games=int(record.games) if record.games is not None else None,
        return_date=record.return_date,
        usage=float(record.usage) if record.usage is not None else None,
        rates={k: float(v) for k, v in record.rates.items()} if record.rates else None,
        note=record.note,
        source_url=record.source_url,
        author=record.author,
        created_at=record.created_at,
        state=state,
        return_earliest=record.return_earliest,
        return_latest=record.return_latest,
        until_date=record.until_date,
        depends_on_player_id=teammate,
        depends_on_name=(names or {}).get(teammate) if teammate is not None else None,
        evidence=[EvidenceItem(**item) for item in (record.evidence or []) if isinstance(item, dict)],
        confidence=record.confidence,
        review_date=record.review_date,
        standing=NoteStanding(**standing) if standing is not None else None,
    )


def player_names(player_ids) -> dict[int, str]:
    wanted = sorted({pid for pid in player_ids if pid is not None})
    if not wanted:
        return {}
    return dict(Player.select(Player.id, Player.name).where(Player.id.in_(wanted)).tuples())


def load_notes(season: str, today: date, engine: EngineClient) -> dict[int, AdjustmentEntry]:
    """Every player's live season note, with how it stands on `today`."""
    records = ProjectionAdjustment.active_for(season, SCOPE_SEASON)
    if not records:
        return {}
    stands = standings_of(records, season, today, engine)
    names = player_names(r.depends_on_player_id for r in records)
    return {r.player_id: note_entry(r, standing=stands.get(r.id), names=names) for r in records}


def stored_line(record: PlayerProjection) -> ProjectionLine:
    """A stored live row as a line: a game he plays, over the games he is expected to play."""
    raw = record.raw if isinstance(record.raw, dict) else {}
    try:
        games = float(raw["games"])
    except (KeyError, TypeError, ValueError):
        games = float(record.projected_gp or 0)
    return ProjectionLine(
        games=round(games, 1),
        min=float(record.min) if record.min is not None else None,
        **{k: float(getattr(record, k) or 0) for k in LINE_KEYS},
    )


def load_live(season: str) -> tuple[Optional[date], dict[int, ProjectionLine]]:
    """The newest live snapshot: its morning, and each player's line in it."""
    rows = PlayerProjection.latest_for_season(season, source=LIVE_SOURCE)
    if not rows:
        return None, {}
    return max(r.as_of_date for r in rows), {r.player_id: stored_line(r) for r in rows}


def note_history_entries(records: list[ProjectionAdjustment], season: str, today: date,
                         engine: EngineClient) -> list[AdjustmentEntry]:
    """Every version of a player's rows as entries; the live season note carries its standing."""
    names = player_names(r.depends_on_player_id for r in records)
    live = [r for r in records if r.scope == SCOPE_SEASON and r.superseded_by_id is None and r.retired_at is None]
    stands = standings_of(live, season, today, engine)
    return [note_entry(r, names=names, standing=stands.get(r.id)) for r in records]


# ---- what a save writes --------------------------------------------------------------------


def evidence_for(news_ids: list[int]) -> tuple[list[dict], list[int]]:
    """The cited news items as the note keeps them, and the ids that are not stored."""
    wanted = list(dict.fromkeys(news_ids))
    if not wanted:
        return [], []
    found = {item.id: item for item in NewsItem.select().where(NewsItem.id.in_(wanted))}
    kept = [
        {
            "type": "news", "id": item.id, "source": item.source, "kind": item.kind,
            "headline": item.headline, "url": item.url,
            "published_at": item.published_at.isoformat() if item.published_at else None,
        }
        for item in (found[i] for i in wanted if i in found)
    ]
    return kept, [i for i in wanted if i not in found]


def note_fields(body: NoteSave, today: date, evidence: list[dict]) -> dict:
    """A save as the columns of its row."""
    return {
        "scope": SCOPE_SEASON,
        "kind": body.kind,
        "minutes": body.minutes,
        "usage": body.usage,
        "games": 0 if body.out_for_season else None,
        "return_date": body.return_date,
        "return_earliest": body.return_earliest,
        "return_latest": body.return_latest,
        "until_date": body.until_date,
        "depends_on_player": body.depends_on_player_id,
        "evidence": evidence or None,
        "confidence": body.confidence,
        "review_date": body.review_date or today + timedelta(days=DEFAULT_REVIEW_DAYS),
        "note": body.note,
        "source_url": body.source_url,
        "author": body.author,
    }


def recent_news(player_id: int, now: Optional[datetime] = None) -> list[EvidenceItem]:
    """The player's stored news of the last three weeks, newest first."""
    since = (now or datetime.now(timezone.utc)) - timedelta(days=NEWS_DAYS)
    when = NewsItem.published_at
    items = (
        NewsItem.select()
        .join(NewsItemPlayer)
        .where((NewsItemPlayer.player == player_id) & ((when >= since) | (when.is_null() & (NewsItem.fetched_at >= since))))
        .order_by(when.desc(nulls="last"), NewsItem.id.desc())
        .limit(NEWS_LIMIT)
    )
    return [
        EvidenceItem(type="news", id=item.id, source=item.source, kind=item.kind, headline=item.headline,
                     url=item.url, published_at=item.published_at)
        for item in items
    ]


# ---- a note tried on -------------------------------------------------------------------------


def tried_note(change: NoteChange, written: datetime, review_date: Optional[date], today: date) -> features.TriedNote:
    """A requested note as the engine is asked about it: as the model would read it once
    saved at `written` (Eastern), due to be read again on `review_date` (the default when a
    save would not say)."""
    return {
        "written": written.replace(tzinfo=None).isoformat(),
        "review_date": (review_date or today + timedelta(days=DEFAULT_REVIEW_DAYS)).isoformat(),
        "minutes": change.minutes,
        "usage": change.usage,
        "out_for_season": change.out_for_season,
        "return_date": change.return_date.isoformat() if change.return_date else None,
        "until_date": change.until_date.isoformat() if change.until_date else None,
        "depends_on": change.depends_on_player_id,
    }


def live_side(side: features.PreviewSide) -> LiveSide:
    return LiveSide(
        line=ProjectionLine(games=round(side["games"], 1), **side["line"]),
        stretches=[
            LiveStretch(first=date.fromisoformat(first), last=date.fromisoformat(last), games=games, chance=chance,
                        minutes=minutes, usage=usage)
            for first, last, games, chance, minutes, usage in stretches(side["timeline"])
        ],
    )


def preview(tried: TriedNote) -> Optional[NotePreview]:
    """The engine's answer as the page shows it: one player's live projection as it stands
    and as the note tried would leave it (or with no note at all). None when the model does
    not project him: no game this season and no preseason projection."""
    if tried.as_of is None or tried.before is None or tried.after is None:
        return None
    return NotePreview(
        player_id=tried.player_id, as_of=tried.as_of, before=live_side(tried.before), after=live_side(tried.after),
        standing=NoteStanding(**tried.standing) if tried.standing is not None else None,
    )


def confidences() -> list[str]:
    return list(CONFIDENCES)
