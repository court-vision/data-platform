"""
What the analyst is shown: the morning's facts about each player, gathered
once (the Live rankings plan, step 4).

Three things are built here, from the morning the live projection was built on
(the pricing engine's own reading of the season, `services.clients.engine_client.Reading`,
and its rows for the day) and from the stored news:

- each player's `Subject` for the screen (`services.facts.analyst_screen`): what
  changed for him since his last read;
- the **packet** one read is sent (`POST /v1/internal/jobs/analyst/read` on
  the backend): what the projection assumes about him, his last games, the
  feed's verdict, his team's rotation, the stored items about him with a `ref`
  each, the notes he carries and the bounds a note is held to;
- the packet's **fingerprint**: a hash of the facts a read turns on (his
  newest items, the feed's verdict, whether the projection has him out, the
  notes he carries, which teammates are out). A player whose fingerprint is
  the one his last completed read saw is not read again, so a rule that keeps
  firing (a rank gap lasts for weeks) costs one read, not one a morning.

An item is citable when a note may rest on it: a news item of kind injury,
availability, lineup or transaction, or a report from the availability log.
Never a rumor or a performance recap.

`gather` reads the database, and `recent_games` the box scores of the few
players picked; how the notes stand is the engine's to say (`to_stand`, `stand`).
Everything else is pure.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Mapping, Optional, Sequence, overload

import pytz
from peewee import fn
from typestry import backend_jobs, features

from cv_core.db.models.nba import (
    AnalystRead,
    AvailabilityReport,
    DailyRanking,
    Game,
    NewsItem,
    NewsItemPlayer,
    Player,
    PlayerAvailability,
    PlayerGameStats,
    ProjectionAdjustment,
)
from cv_core.db.models.nba.analyst_reads import SETTLED
from cv_core.db.models.nba.daily_rankings import BOARD_POINTS, SOURCE_CV, SOURCE_ESPN
from cv_core.db.models.nba.projection_adjustments import SCOPE_ANALYST, SCOPE_SEASON
from services.facts.analyst_screen import (
    PROMINENT_MINUTES,
    Candidate,
    StatusChange,
    Subject,
    TeammateChange,
)
from services.clients import engine_client
from services.clients.engine_client import Reading
from services.facts.projection_notes import asked_note
from services.facts.stretches import stretches

EASTERN = pytz.timezone("US/Eastern")

# How far back a read is shown a player's items, and how many
LOOKBACK_DAYS = 14
MAX_NEWS = 12
MAX_REPORTS = 6
# For a player who is out, the newest injury news from before those days too: what he was operated on and
# the timetable he was given are told once, when it happens. Back past a summer
MAX_OLDER = 3
OLDER_DAYS = 240
TEXT_CHARS = 700
# With no earlier read, what counts as new
NEW_DAYS = 2
# The feed's verdict that counts as today's, and how far back the one before it is looked for
VERDICT_FRESH_DAYS = 2
VERDICT_BEFORE_DAYS = 10
RECENT_GAMES = 8
# The games his recent minutes are read over: the ones the engine's reading carries
RECENT_MINUTES_GAMES = engine_client.RECENT_GAMES
MAX_TEAMMATES = 12
MAX_RUNS = 8

# The bounds a note is held to (services.facts.analyst_notes checks them)
REVIEW_BY_DAYS = 21
MINUTES_CEILING = 38.0
ROLE_SLACK = 4.0
USAGE_MIN = 0.6
USAGE_MAX = 1.4

# How the engine says a note stands (`features.NoteStanding`'s `state`), of the states told apart here
IN_FORCE = "in_force"
REVIEW_DUE = "review_due"

CITABLE_KINDS = frozenset({"injury", "availability", "lineup", "transaction"})
# The box score's own reports are facts the projection already reads, not news
REPORT_SOURCES = ("nba_report", "espn_injuries", "espn_fantasy", "news_claim")
OUT_VERDICTS = frozenset({"out", "doubtful"})
QUESTION_VERDICTS = frozenset({"questionable", "day_to_day"})


@dataclass(frozen=True)
class Projected:
    """What the screen and a read's packet read of one player's projection: his row of the
    morning the engine built on the notes written by hand, to the rounding it is stored at."""

    minutes: float          # in a game he plays (the row's `min`)
    games: float            # he is expected to play from the morning on (`raw.games`)
    runs: tuple             # the row's timeline: runs of alike games, as stored
    known: Optional[features.KnownPart] = None      # what the model was told of his absence (the feed, a note by hand)

    def timeline(self) -> list:
        return list(self.runs)


def projected(rows: Sequence[features.ProjectionRow]) -> dict[int, Projected]:
    """A built morning's rows by player."""
    return {
        row["player"]: Projected(minutes=row["min"], games=row["raw"]["games"], runs=tuple(row["raw"]["timeline"]),
                                 known=row["raw"]["parts"].get("known"))
        for row in rows
    }


@overload
def aware(value: datetime) -> datetime: ...


@overload
def aware(value: None) -> None: ...


def aware(value: Optional[datetime]) -> Optional[datetime]:
    """A stored timestamp as UTC, whichever way the column gave it back."""
    if value is None or value.tzinfo is not None:
        return value
    return value.replace(tzinfo=timezone.utc)


def eastern_label(value: Optional[datetime]) -> Optional[str]:
    return aware(value).astimezone(EASTERN).strftime("%Y-%m-%d %H:%M") if value is not None else None


def _clip(text: str, limit: int = TEXT_CHARS) -> str:
    text = " ".join((text or "").split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


@dataclass(frozen=True)
class Item:
    """A stored item about a player, as a read is shown it."""

    ref: str                            # news:<id> or report:<id>
    kind: str
    citable: bool
    source: str
    at: Optional[datetime]              # when the source published it
    seen: Optional[datetime]            # when it was stored here
    text: str
    evidence: dict = field(default_factory=dict, compare=False)     # as a note keeps it

    def as_packet(self) -> backend_jobs.AnalystItem:
        return {"ref": self.ref, "kind": self.kind, "citable": self.citable, "source": self.source,
                "at": eastern_label(self.at or self.seen), "text": self.text}


@dataclass(frozen=True)
class Feed:
    """The availability feed on one player: his newest verdict and the one before it."""

    verdict: Optional[str] = None
    game_date: Optional[date] = None
    expected_return: Optional[date] = None
    reason: Optional[str] = None
    changed_at: Optional[datetime] = None
    before: Optional[str] = None


@dataclass
class Gathered:
    """Everything the screen and the packets read beyond the projection itself."""

    season: str
    as_of: date
    now: datetime
    names: dict[int, str] = field(default_factory=dict)
    items: dict[int, list[Item]] = field(default_factory=dict)              # newest first
    feed: dict[int, Feed] = field(default_factory=dict)
    analyst_notes: dict[int, ProjectionAdjustment] = field(default_factory=dict)
    owner_notes: dict[int, ProjectionAdjustment] = field(default_factory=dict)
    # How each of those stands this morning, by its id, and the analyst's own also as each would stand were its
    # review date not the thing in question (what a read may keep of it). The engine says (`stand`)
    standings: dict[int, features.NoteStanding] = field(default_factory=dict)
    kept: dict[int, features.NoteStanding] = field(default_factory=dict)
    last_reads: dict[int, datetime] = field(default_factory=dict)           # his newest read that came to an answer
    fingerprints: dict[int, str] = field(default_factory=dict)              # ... and what it saw
    cv_ranks: dict[int, int] = field(default_factory=dict)
    espn_ranks: dict[int, int] = field(default_factory=dict)
    season_end: Optional[date] = None

    def since(self, player_id: int) -> datetime:
        """From when a thing counts as new for him."""
        return self.last_reads.get(player_id) or self.now - timedelta(days=NEW_DAYS)


# ---- the one trip to the database -----------------------------------------------------------


def news_evidence(item_id: int, source: str, kind: str, headline: str, url: Optional[str],
                  published_at: Optional[datetime]) -> dict:
    """A news item as a note keeps it (the shape `services.facts.projection_notes.evidence_for` writes)."""
    return {"type": "news", "id": item_id, "source": source, "kind": kind, "headline": headline, "url": url,
            "published_at": published_at.isoformat() if published_at else None}


def news_item(row: Iterable) -> Item:
    """A stored news item: a row of `news_columns`."""
    item_id, source, kind, headline, body, url, published, fetched = row
    text = headline if not body else f"{headline.rstrip('. ')}. {body}"
    return Item(
        ref=f"news:{item_id}", kind=kind, citable=kind in CITABLE_KINDS, source=source,
        at=aware(published), seen=aware(fetched), text=_clip(text),
        evidence=news_evidence(item_id, source, kind, headline, url, aware(published)),
    )


def news_columns() -> tuple:
    N = NewsItem
    return N.id, N.source, N.kind, N.headline, N.body, N.url, N.published_at, N.fetched_at


def older_items(now: datetime, out_now: Iterable[int]) -> dict[int, list[Item]]:
    """The newest injury news on each of these players from before the days `load_items` reads, newest first,
    the same headline once."""
    N = NewsItem
    when = fn.COALESCE(N.published_at, N.fetched_at)
    rows = (
        N.select(NewsItemPlayer.player, *news_columns())
        .join(NewsItemPlayer)
        .where(NewsItemPlayer.player.in_(sorted(set(out_now))) & (N.kind == "injury")
               & (when < now - timedelta(days=LOOKBACK_DAYS)) & (when >= now - timedelta(days=OLDER_DAYS)))
        .order_by(when.desc(), N.id.desc())
        .tuples()
    )
    out: dict[int, list[Item]] = {}
    for pid, *row in rows:
        mine = out.setdefault(pid, [])
        item = news_item(row)
        if len(mine) < MAX_OLDER and all(i.evidence["headline"] != item.evidence["headline"] for i in mine):
            mine.append(item)
    return out


def load_items(now: datetime) -> dict[int, list[Item]]:
    """Every player's stored items of the last `LOOKBACK_DAYS`, newest first."""
    since = now - timedelta(days=LOOKBACK_DAYS)
    out: dict[int, list[Item]] = {}

    N = NewsItem
    when = fn.COALESCE(N.published_at, N.fetched_at)
    news = (
        N.select(NewsItemPlayer.player, N.content_hash, *news_columns())
        .join(NewsItemPlayer)
        .where(when >= since)
        .order_by(when.desc(), N.id.desc())
        .tuples()
    )
    told: dict[int, set[str]] = {}              # the same story from two sources is shown once
    counts: dict[int, int] = {}
    for pid, content_hash, *row in news:
        if counts.get(pid, 0) >= MAX_NEWS:
            continue
        if content_hash:
            if content_hash in told.setdefault(pid, set()):
                continue
            told[pid].add(content_hash)
        counts[pid] = counts.get(pid, 0) + 1
        out.setdefault(pid, []).append(news_item(row))

    R = AvailabilityReport
    reports = (
        R.select(R.player, R.id, R.source, R.status, R.reason, R.detail, R.expected_return, R.game_date,
                 R.source_time, R.observed_at, R.news_item)
        .where((R.observed_at >= since) & R.source.in_(REPORT_SOURCES))
        .order_by(R.observed_at.desc(), R.id.desc())
        .tuples()
    )
    counts = {}
    for pid, report_id, source, status, reason, detail, back, game_date, source_time, observed, news_id in reports:
        if counts.get(pid, 0) >= MAX_REPORTS:
            continue
        if news_id is not None and any(i.ref == f"news:{news_id}" for i in out.get(pid, ())):
            continue                            # a claim read off a news item he is already shown
        counts[pid] = counts.get(pid, 0) + 1
        parts = [f"{status.capitalize()} for {game_date.isoformat()}"]
        if reason:
            parts.append(reason)
        if detail:
            parts.append(detail)
        if back is not None:
            parts.append(f"Expected back {back.isoformat()}")
        headline = ". ".join(p.rstrip(". ") for p in parts)
        published = aware(source_time) or aware(observed)
        out.setdefault(pid, []).append(Item(
            ref=f"report:{report_id}", kind="availability", citable=True, source=source,
            at=published, seen=aware(observed), text=_clip(headline),
            evidence={"type": "report", "id": report_id, "source": source, "kind": "availability",
                      "headline": _clip(headline, 200), "url": None,
                      "published_at": published.isoformat() if published else None},
        ))

    for items in out.values():
        items.sort(key=lambda i: (i.at or i.seen or since), reverse=True)
    return out


def status_class(verdict: Optional[str]) -> str:
    """Out, a question, or in: a move between these is a change of status."""
    if verdict in OUT_VERDICTS:
        return "out"
    return "questionable" if verdict in QUESTION_VERDICTS else "in"


def load_feed(as_of: date) -> dict[int, Feed]:
    """Each player's newest verdict of the last two days, the verdict he had before it, and for one who is
    out the day ESPN's list expects him back: the source that ruled him out seldom gives one."""
    A = PlayerAvailability
    listed = AvailabilityReport.espn_list(as_of)
    rows = (
        A.select(A.player, A.game_date, A.verdict, A.expected_return, A.reason, A.previous_verdict, A.changed_at)
        .where((A.game_date <= as_of) & (A.game_date >= as_of - timedelta(days=VERDICT_BEFORE_DAYS)))
        .order_by(A.player, A.game_date.desc())
        .tuples()
    )
    by_player: dict[int, list[tuple]] = {}
    for row in rows:
        by_player.setdefault(row[0], []).append(row[1:])
    out: dict[int, Feed] = {}
    for pid, history in by_player.items():
        game_date, verdict, back, reason, previous, changed_at = history[0]
        if game_date < as_of - timedelta(days=VERDICT_FRESH_DAYS):
            continue
        if previous is not None and status_class(previous) != status_class(verdict):
            before = previous                   # it moved during the day of that game
        else:
            before = history[1][1] if len(history) > 1 else None
        if verdict == "out" and pid in listed:
            back = listed[pid].back
        out[pid] = Feed(verdict=verdict, game_date=game_date, expected_return=back, reason=reason,
                        changed_at=aware(changed_at), before=before)
    return out


def load_last_reads(season: str) -> tuple[dict[int, datetime], dict[int, str]]:
    """Each player's newest read that came to an answer: when, and the fingerprint it saw."""
    R = AnalystRead
    when: dict[int, datetime] = {}
    prints: dict[int, str] = {}
    rows = (
        R.select(R.player, R.created_at, R.fingerprint)
        .where((R.season == season) & R.outcome.in_(SETTLED))
        .order_by(R.created_at.desc(), R.id.desc())
        .tuples()
    )
    for pid, created_at, fingerprint_ in rows:
        if pid not in when:
            when[pid] = aware(created_at)
            prints[pid] = fingerprint_
    return when, prints


def load_ranks(season: str, as_of: date) -> tuple[dict[int, int], dict[int, int]]:
    """The points board's ranks: ours this morning, and ESPN's newest."""
    cv = DailyRanking.ranks_on(as_of, SOURCE_CV, BOARD_POINTS)
    espn_day = (
        DailyRanking.select(fn.MAX(DailyRanking.as_of_date))
        .where((DailyRanking.source == SOURCE_ESPN) & (DailyRanking.season == season)
               & (DailyRanking.as_of_date <= as_of))
        .scalar()
    )
    espn = DailyRanking.ranks_on(espn_day, SOURCE_ESPN, BOARD_POINTS) if espn_day is not None else {}
    return cv, espn


def gather(season: str, as_of: date, now: Optional[datetime] = None) -> Gathered:
    """Everything a morning of reads needs that is stored here."""
    # Imported here: the pipelines package imports this module on its way up
    from services.facts.readiness import REGULAR_SEASON_PREFIX

    now = aware(now) or datetime.now(timezone.utc)
    last_reads, fingerprints = load_last_reads(season)
    cv_ranks, espn_ranks = load_ranks(season, as_of)
    season_end = (
        Game.select(fn.MAX(Game.game_date))
        .where((Game.season == season) & Game.game_id.startswith(REGULAR_SEASON_PREFIX))
        .scalar()
    )
    feed, items = load_feed(as_of), load_items(now)
    out_now = [pid for pid, told in feed.items() if status_class(told.verdict) == "out"]
    for pid, older in older_items(now, out_now).items():
        items.setdefault(pid, []).extend(older)
    return Gathered(
        season=season, as_of=as_of, now=now,
        names=dict(Player.select(Player.id, Player.name).tuples()),
        items=items, feed=feed,
        analyst_notes={r.player_id: r for r in ProjectionAdjustment.active_for(season, SCOPE_ANALYST)},
        owner_notes={r.player_id: r for r in ProjectionAdjustment.active_for(season, SCOPE_SEASON)},
        last_reads=last_reads, fingerprints=fingerprints,
        cv_ranks=cv_ranks, espn_ranks=espn_ranks, season_end=season_end,
    )


# ---- what the projection says about a player ------------------------------------------------


def model_out(projection: Optional[Projected]) -> bool:
    """Whether the projection has him out this morning on what it was told: the feed rules him out of his
    next game, or a note says he is out until a day."""
    known = projection.known if projection is not None else None
    return known is not None and (known["out_next"] or known["out_for_season"] or known.get("note") is not None)


def member_out(member: features.TeamRegular, live: Mapping[int, Projected]) -> bool:
    return member["missed_in_a_row"] > 0 or model_out(live.get(member["player_id"]))


def recent_minutes(minutes: Sequence[float], games: int = RECENT_MINUTES_GAMES) -> tuple[Optional[float], int]:
    """His minutes a game over his last games played, and how many that was."""
    last = list(minutes[-games:])
    return (round(sum(last) / len(last), 1), len(last)) if last else (None, 0)


def to_stand(gathered: Gathered) -> list[features.AskedNote]:
    """Every live note, as the engine is asked how it stands: the owner's, the analyst's, and the analyst's
    again, each as if it were due to be read no sooner than today."""
    own = list(gathered.analyst_notes.values())
    return [
        *(asked_note(note) for note in (*gathered.owner_notes.values(), *own)),
        *(asked_note(note, review_date=max(note.review_date, gathered.as_of)) for note in own),
    ]


def stand(gathered: Gathered, told: Sequence[features.NoteStanding]) -> None:
    """Files the engine's answer to `to_stand`."""
    own = [note.id for note in gathered.analyst_notes.values()]
    ids = [note.id for note in gathered.owner_notes.values()] + own
    gathered.standings = dict(zip(ids, told))
    gathered.kept = dict(zip(own, told[len(ids):], strict=True))


def note_due(record: ProjectionAdjustment, found: features.NoteStanding, as_of: date) -> Optional[str]:
    """Why the analyst's own note should be read again this morning, or None."""
    if found["state"] == REVIEW_DUE:
        return f"His note passed its review date, {record.review_date.isoformat()}, and is no longer applied"
    if found["reasons"]:
        ended = "has ended" if found["state"] != IN_FORCE else "has ended in part"
        return f"His note {ended}: {'; '.join(found['reasons'])}"
    if record.review_date <= as_of:
        return "His note is due to be read again today"
    return None


def own_state(gathered: Gathered, player_id: int) -> Optional[list]:
    """The analyst's own note as the fingerprint reads it: how it stands, not which row it is."""
    record = gathered.analyst_notes.get(player_id)
    if record is None:
        return None
    found = gathered.standings[record.id]
    return [found["state"], found["games"], found["role"], note_due(record, found, gathered.as_of) is not None]


def just_written(record: ProjectionAdjustment) -> list:
    """`own_state` of a note written this moment: all that it says holds, and it is due on a later day
    (services.facts.analyst_notes writes no other)."""
    return [IN_FORCE, record.return_date is not None or record.games == 0,
            record.minutes is not None or record.usage is not None, False]


def subjects(
    gathered: Gathered,
    reading: Reading,
    live: Mapping[int, Projected],
) -> list[Subject]:
    """Every projected player as the screen sees him this morning, in the order the engine's
    reading of the season holds them."""
    recent_cut = gathered.now - timedelta(days=NEW_DAYS)

    def feed_change(pid: int, since: datetime) -> Optional[StatusChange]:
        feed = gathered.feed.get(pid)
        if feed is None or feed.changed_at is None or feed.changed_at < since:
            return None
        if status_class(feed.before) == status_class(feed.verdict):
            return None
        return StatusChange(was=feed.before, now=feed.verdict)

    # Each team's prominent players whose status moved in the last two days
    moved: dict[str, list[tuple[int, TeammateChange]]] = {}
    for team, members in reading.regulars.items():
        for member in members:
            if member["usual_minutes"] < PROMINENT_MINUTES:
                continue
            mate = member["player_id"]
            change = feed_change(mate, recent_cut)
            if change is None or "out" not in (status_class(change.was), status_class(change.now)):
                continue
            moved.setdefault(team, []).append((mate, TeammateChange(
                name=gathered.names.get(mate, f"player {mate}"),
                minutes=round(member["usual_minutes"], 1), out=status_class(change.now) == "out",
            )))

    out: list[Subject] = []
    for pid, state in reading.players.items():
        projection = live.get(pid)
        if projection is None:
            continue
        items = gathered.items.get(pid, [])
        since = gathered.since(pid)
        note = gathered.analyst_notes.get(pid)
        due = None
        if note is not None:
            due = note_due(note, gathered.standings[note.id], gathered.as_of)
        minutes, games = recent_minutes(state["last_minutes"])
        last_read = gathered.last_reads.get(pid)
        out.append(Subject(
            player_id=pid,
            name=gathered.names.get(pid, f"player {pid}"),
            minutes_usual=round(state["usual_minutes"], 1),
            out_now=model_out(projection) or state["missed_in_a_row"] > 0,
            missed_in_a_row=state["missed_in_a_row"],
            days_since_read=(gathered.now - last_read).days if last_read is not None else None,
            citable_items=sum(1 for i in items if i.citable),
            new_items=tuple(i.kind for i in items if i.citable and i.seen is not None and i.seen >= since),
            status_change=feed_change(pid, since),
            teammate_changes=tuple(change for other, change in moved.get(state["team"] or "", ()) if other != pid),
            recent_minutes=minutes, recent_games=games,
            projected_minutes=round(projection.minutes, 1),
            cv_rank=gathered.cv_ranks.get(pid), espn_rank=gathered.espn_ranks.get(pid),
            has_note=note is not None, has_owner_note=pid in gathered.owner_notes, note_due=due,
        ))
    return out


# ---- the packet one read is sent -------------------------------------------------------------


def note_packet(record: ProjectionAdjustment, found: features.NoteStanding, names: Mapping[int, str]) -> dict:
    """A live note as a read is shown it."""
    teammate = record.depends_on_player_id
    cites = [f"{e.get('type', 'news')}:{e.get('id')}" for e in (record.evidence or [])
             if isinstance(e, dict) and e.get("id") is not None]
    out = {
        "written": aware(record.created_at).astimezone(EASTERN).date().isoformat(),
        "kind": record.kind,
        "return_date": record.return_date.isoformat() if record.return_date else None,
        "return_earliest": record.return_earliest.isoformat() if record.return_earliest else None,
        "return_latest": record.return_latest.isoformat() if record.return_latest else None,
        "out_for_season": record.games is not None and int(record.games) == 0,
        "minutes": float(record.minutes) if record.minutes is not None else None,
        "usage": float(record.usage) if record.usage is not None else None,
        "until_date": record.until_date.isoformat() if record.until_date else None,
        "until_player_id": teammate,
        "until_player": names.get(teammate) if teammate is not None else None,
        "confidence": record.confidence,
        "review_date": record.review_date.isoformat() if record.review_date else None,
        "reason": record.note,
        "cites": cites,
        "standing": {"state": found["state"], "games_part_applies": found["games"], "role_part_applies": found["role"],
                     "why": list(found["reasons"])},
    }
    return {k: v for k, v in out.items() if v is not None}


def bounds(as_of: date, usual: float, recent: Optional[float], vacated: float, season_end: Optional[date]) -> dict:
    """The limits a note is held to. A backup cannot be given more minutes than
    the players who are out left behind, on top of what he plays already."""
    ceiling = min(MINUTES_CEILING, max(usual, recent or 0.0) + vacated + ROLE_SLACK)
    out = {
        "minutes_max": round(max(ceiling, 0.0), 1),
        "usage_min": USAGE_MIN,
        "usage_max": USAGE_MAX,
        "review_by": (as_of + timedelta(days=REVIEW_BY_DAYS)).isoformat(),
    }
    if season_end is not None:
        out["season_end"] = season_end.isoformat()
    return out


def recent_games(player_ids: Iterable[int], season: str, day: date, limit: int = RECENT_GAMES) -> dict[int, list[dict]]:
    """Each player's last games through `day`, newest first."""
    G = PlayerGameStats
    out: dict[int, list[dict]] = {}
    for pid, game_date, team, minutes, pts, reb, ast in (
        G.select(G.player, G.game_date, G.team, G.min, G.pts, G.reb, G.ast)
        .where(G.player.in_(sorted(set(player_ids))) & (G.season == season) & (G.season_type == "regular")
               & (G.game_date <= day) & G.game.is_null(False) & G.team.is_null(False))
        .order_by(G.player, G.game_date.desc())
        .tuples()
    ):
        mine = out.setdefault(pid, [])
        if len(mine) < limit:
            mine.append({"date": game_date.isoformat(), "team": team, "min": round(float(minutes or 0), 1),
                         "pts": round(pts or 0), "reb": round(reb or 0), "ast": round(ast or 0)})
    return out


def packet(
    candidate: Candidate,
    gathered: Gathered,
    reading: Reading,
    live: Mapping[int, Projected],
    games: Sequence[dict] = (),
) -> backend_jobs.AnalystReadReq:
    """The body of one read. `games`: his last ones (`recent_games`)."""
    pid = candidate.player_id
    state = reading.players[pid]
    projection = live[pid]
    known = projection.known
    feed = gathered.feed.get(pid)
    names = gathered.names
    usual = round(state["usual_minutes"], 1)
    last_five, _games = recent_minutes(state["last_minutes"])

    mates = sorted((m for m in reading.regulars.get(state["team"] or "", ()) if m["player_id"] != pid),
                   key=lambda m: (-m["usual_minutes"], m["player_id"]))
    teammates: list[backend_jobs.AnalystTeammate] = []
    for member in mates[:MAX_TEAMMATES]:
        mate = member["player_id"]
        told = live[mate].known if mate in live else None
        verdict = gathered.feed.get(mate)
        entry: backend_jobs.AnalystTeammate = {
            "player_id": mate, "name": names.get(mate, f"player {mate}"),
            "minutes": round(member["usual_minutes"], 1), "out": member_out(member, live),
        }
        if verdict is not None and verdict.verdict:
            entry["status"] = verdict.verdict
        if told is not None and told["return_date"] is not None:
            entry["expected_return"] = told["return_date"]
        teammates.append(entry)
    vacated = sum(m["usual_minutes"] for m in mates if member_out(m, live))

    body: backend_jobs.AnalystReadReq = {
        "season": gathered.season,
        "as_of": gathered.as_of.isoformat(),
        "player_id": pid,
        "name": names.get(pid, f"player {pid}"),
        "team": state["team"],
        "reasons": [r.text for r in candidate.reasons],
        "projection": {
            "out_now": model_out(projection),
            "return_date": known["return_date"] if known else None,
            "out_for_season": bool(known and known["out_for_season"]),
            "missed_in_a_row": state["missed_in_a_row"],
            "games_played": state["games_played"],
            "minutes_usual": usual,
            "minutes_last_five": last_five,
            "minutes": round(projection.minutes, 1),
            "games_expected": round(projection.games, 1),
            "team_games_left": reading.games_left.get(state["team"] or "", 0),
            "timeline": stretches(projection.timeline())[:MAX_RUNS],
        },
        "recent_games": list(games),
        "teammates": teammates,
        "items": [item.as_packet() for item in gathered.items.get(pid, [])],
        "bounds": bounds(gathered.as_of, usual, last_five, vacated, gathered.season_end),
    }
    if feed is not None and feed.verdict:
        body["availability"] = {
            k: v for k, v in {
                "verdict": feed.verdict, "for_game_on": feed.game_date.isoformat() if feed.game_date else None,
                "reason": feed.reason, "before": feed.before,
                "expected_return": feed.expected_return.isoformat() if feed.expected_return else None,
            }.items() if v is not None
        }
    own = gathered.analyst_notes.get(pid)
    if own is not None:
        body["own_note"] = note_packet(own, gathered.standings[own.id], names)
    owner = gathered.owner_notes.get(pid)
    if owner is not None:
        body["owner_note"] = note_packet(owner, gathered.standings[owner.id], names)
    return body


def last_stored(refs: Iterable[str], kind: str) -> Optional[str]:
    """The ref of this kind that was stored last, whatever date its source put on it.

    Ids are handed out as items are stored, so the highest is the last to
    arrive. The newest by its own date is not: a source can publish, or be
    fetched, late, and such an item is new to a read while sitting below one
    it has already seen.
    """
    ids = [int(ref.split(":", 1)[1]) for ref in refs if ref.startswith(f"{kind}:")]
    return f"{kind}:{max(ids)}" if ids else None


def fingerprint(body: Mapping, own: Optional[list], owner_note_id: Optional[int]) -> str:
    """A hash of the facts a read turns on.

    The news item and the report that were stored last (an older item ageing
    out of the window is not news), the feed's verdict, whether the projection
    has him out and until when, how the analyst's own note stands
    (`own_state`), which note the owner has written, and which of his
    teammates are out. Not the morning, not the box scores, not a rank: those
    move every day.
    """
    refs = [item["ref"] for item in body.get("items", ())]
    availability = body.get("availability") or {}
    projection = body.get("projection") or {}
    facts = {
        "news": last_stored(refs, "news"),
        "report": last_stored(refs, "report"),
        "feed": [availability.get("verdict"), availability.get("expected_return")],
        "model": [projection.get("out_now"), projection.get("return_date"), projection.get("out_for_season")],
        "own": own,
        "owner": owner_note_id,
        "out": sorted(t["player_id"] for t in body.get("teammates", ()) if t.get("out")),
    }
    return hashlib.sha256(json.dumps(facts, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
