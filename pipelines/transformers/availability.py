"""
The availability resolver: what each source said about a player, in, one
verdict out. Pure: no I/O, no ORM, no clock (docs/NEWS_AND_INJURY_PIPELINES_PLAN.md § 2).

Within one source the newest report is its word: for the three snapshot
sources (the box score and both ESPN feeds, read whole on every poll) the one
we saw last, for the others the one written last (its own `source_time`, else
when we saw it):

    nba_boxscore    INACTIVE -> out, ACTIVE -> available; `final`, the inactive
                    list the teams hand the scorer
    nba_report      the official report's status for that game, as is
    espn_injuries   Out -> out; Day-To-Day -> day_to_day, ESPN's word for a
                    player between out and playing. Either one, once ESPN's
                    return date is on or before the game, takes the status the
                    blurb gives *this* game (`blurb_status`): out when he won't
                    play, else the last of doubtful, questionable (or a
                    game-time decision) or probable; day_to_day when it names
                    none for the game
    espn_fantasy    already normalized by the extractor (OUT / SUSPENSION /
                    INJURY_RESERVE -> out, DOUBTFUL -> doubtful, ...)
    news_claim      a claim extracted from free text, at its own confidence

Between sources (James, 2026-12-05: news often comes before the official
report, so news moves the status first and the report is the real thing once
it speaks):

1. The box score is final and beats everything.
2. The sources that say something about *this game* at a time of their own are
   weighed by that time, and the latest word wins: the report (the stamp of the
   report that first read that way), a news claim (when it was published), and
   ESPN's list where it speaks for the game (when its note was written): an Out
   that runs through the game, or a note that names the game's status. So the
   report beats older news, newer news beats an older report, and the report
   takes over again the next time its line changes. A tie goes to the
   higher-ranked source (`SOURCE_RANK`).
3. When none of them speaks for the game, the rest fall back in rank order:
   ESPN's list (a bare Day-To-Day, or a player it stopped naming), then ESPN
   fantasy's word. These say how he is, not what he is for this game, so they
   never overrule a source that does, however late they were read.

Floor (decision 3): until the box score has spoken, the verdict is never better
than out while ESPN fantasy has the player out, because ESPN's own lineup rules
treat him as out regardless. A final box-score verdict overrides the floor.

A player with a game and no report at all has no verdict row (he is available);
`resolve` returns None for him. `next_row` decides what the stored verdict row
becomes and whether its verdict *changed*, which is the only thing the
late-scratch reactor ever hears about.

The rest is the vocabulary the pipeline maps each feed into: ESPN fantasy's
`injuryStatus` (`fantasy_status`), the live box score's player list
(`boxscore_players`), and the words that name an opponent in a blurb
(`team_day_words`).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from typing import Iterable, Mapping, Optional, Sequence
from zoneinfo import ZoneInfo

from pipelines.transformers.minutes import seconds_played
from utils.espn_helpers import ESPN_INJURY_STATUSES

ET = ZoneInfo("America/New_York")

SOURCE_RANK: tuple[str, ...] = ("nba_boxscore", "nba_report", "espn_injuries", "espn_fantasy", "news_claim")
CONFIDENCE: Mapping[str, int] = {
    "nba_boxscore": 100,
    "nba_report": 90,
    "espn_injuries": 80,
    "espn_fantasy": 70,
}
VERDICTS: frozenset[str] = frozenset({"out", "doubtful", "questionable", "day_to_day", "probable", "available", "unknown"})
# Verdict changes the reactor acts on (decision 8); the rest only update the row.
REACTION_VERDICTS: frozenset[str] = frozenset({"out", "doubtful", "available"})
# Read whole on every poll, so the last one seen is the source's current word.
# The others are documents: a later-written one wins even if read first.
SNAPSHOT_SOURCES: frozenset[str] = frozenset({"nba_boxscore", "espn_injuries", "espn_fantasy"})
# Every row of these is about one game, at a time of its own. ESPN's list is
# only sometimes (`espn_injuries_claim`); ESPN fantasy never is.
GAME_SOURCES: frozenset[str] = frozenset({"nba_report", "news_claim"})

# ESPN fantasy `injuryStatus` -> report status (plan § 2, step 4): cv-core's map.
FANTASY_STATUSES: Mapping[str, str] = ESPN_INJURY_STATUSES

# A verdict as nba.player_injuries words it, the words that table has always
# stored (ESPN's tiers, capitalized). It has no day-to-day: its readers take one
# as questionable, as they always have.
INJURY_LABELS: Mapping[str, str] = {
    "out": "Out",
    "doubtful": "Doubtful",
    "questionable": "Questionable",
    "day_to_day": "Questionable",
    "probable": "Probable",
    "available": "Available",
}

# notPlayingReason prefixes for a player on the active list who is not playing:
# did not dress, not with the team, out hurt or ill. INACTIVE_* comes with status
# INACTIVE. A coach's DNP (DNP_COACH) was available.
_BOX_OUT_REASONS: tuple[str, ...] = ("DND", "NWT", "DNP_INJURY", "DNP_ILLNESS", "DNP_PERSONAL")
_BOX_COACH_REASON = "DNP_COACH"

# The words a blurb uses for each team: city (or its short form) and nickname.
TEAM_WORDS: Mapping[str, tuple[str, ...]] = {
    "ATL": ("Atlanta", "Hawks"),
    "BOS": ("Boston", "Celtics"),
    "BKN": ("Brooklyn", "Nets"),
    "CHA": ("Charlotte", "Hornets"),
    "CHI": ("Chicago", "Bulls"),
    "CLE": ("Cleveland", "Cavaliers", "Cavs"),
    "DAL": ("Dallas", "Mavericks", "Mavs"),
    "DEN": ("Denver", "Nuggets"),
    "DET": ("Detroit", "Pistons"),
    "GSW": ("Golden State", "Warriors"),
    "HOU": ("Houston", "Rockets"),
    "IND": ("Indiana", "Pacers"),
    "LAC": ("Los Angeles", "Clippers"),
    "LAL": ("Los Angeles", "Lakers"),
    "MEM": ("Memphis", "Grizzlies"),
    "MIA": ("Miami", "Heat"),
    "MIL": ("Milwaukee", "Bucks"),
    "MIN": ("Minnesota", "Timberwolves", "Wolves"),
    "NOP": ("New Orleans", "Pelicans"),
    "NYK": ("New York", "Knicks"),
    "OKC": ("Oklahoma City", "Thunder"),
    "ORL": ("Orlando", "Magic"),
    "PHI": ("Philadelphia", "76ers", "Sixers"),
    "PHX": ("Phoenix", "Suns"),
    "POR": ("Portland", "Trail Blazers", "Blazers"),
    "SAC": ("Sacramento", "Kings"),
    "SAS": ("San Antonio", "Spurs"),
    "TOR": ("Toronto", "Raptors"),
    "UTA": ("Utah", "Jazz"),
    "WAS": ("Washington", "Wizards"),
}
_WEEKDAYS: tuple[str, ...] = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")

# Future-tense "he won't play" phrasing, as Rotowire writes it. A bare "not play"
# would also catch recaps ("did not play in Wednesday's loss"), so it is not here;
# nor is a ruling denied ("hasn't been ruled out") or only possible ("could sit out").
_WONT_PLAY = re.compile(
    r"\b(won'?t play|will not play|(?:is not|isn'?t|not) expected to play"
    r"|(?<!not been )(?<!n't been )(?<!not )ruled out|is out"
    r"|(?<!could )(?<!may )(?<!might )sits? out|will sit|will miss|will be rested|to be rested)\b",
    re.IGNORECASE,
)
# The status a blurb gives a game, as Rotowire writes it: listed, upgraded or
# downgraded to doubtful, questionable or probable, or a game-time decision
# (questionable). Said in the past tense it is a recap ("was questionable before
# the game", "had been listed as doubtful", "was initially listed as probable");
# an upgrade stays news in any tense.
_GAME_STATUS = re.compile(r"\b(doubtful|questionable|game[- ]time decision|probable)\b", re.IGNORECASE)
_RECAP_BEFORE = re.compile(
    r"\b(?:was|were|had been)\s+(?:\w+ly\s+)?(?:listed\s+as\s+|considered\s+)?(?:an?\s+)?$", re.IGNORECASE,
)
_GAME_STATUS_WORDS: Mapping[str, str] = {
    "doubtful": "doubtful", "questionable": "questionable", "probable": "probable",
    "game-time decision": "questionable", "game time decision": "questionable",
}
# A weekday names this game only in a blurb written in the week before it.
_WEEKDAY_WINDOW_DAYS = 6
_SAME_DAY_WORDS: tuple[str, ...] = ("tonight", "today", "this evening")
# A sentence end, or the semicolon Rotowire joins a recap and a ruling with.
_SENTENCE_END = re.compile(r"(?<=[.!?;])\s+")


@dataclass(frozen=True)
class Report:
    """One stored observation (a row of nba.availability_reports)."""

    source: str
    status: str                              # out | doubtful | questionable | day_to_day | probable | available | inactive | active
    observed_at: datetime
    source_time: Optional[datetime] = None
    game_id: Optional[str] = None
    reason: Optional[str] = None
    detail: Optional[str] = None             # the source's wording (ESPN's shortComment for espn_injuries)
    expected_return: Optional[date] = None
    confidence: Optional[int] = None

    @property
    def when(self) -> datetime:
        return self.source_time or self.observed_at


@dataclass(frozen=True)
class Verdict:
    verdict: str
    decided_by: Optional[str]                # the source whose word it is; None when no source's
    final: bool = False
    game_id: Optional[str] = None
    reason: Optional[str] = None
    detail: Optional[str] = None
    expected_return: Optional[date] = None
    confidence: Optional[int] = None


@dataclass(frozen=True)
class GameContext:
    """What the resolver needs to know about the player's game on `game_date`.

    `day_words` are the words that name this game in a blurb: the weekday
    ("Tuesday") and the opponent ("Lakers", "Los Angeles"), both only in a blurb
    written in the six days before the game. "Tonight" and "today" name it only when
    the blurb was written on the game's ET date.

    `next_game` is set on a date his team is off: his team's next game, the one
    a verdict written that day speaks for (`cv_core.availability.verdict_game`),
    so a blurb is read against it.
    """

    game_date: date
    has_game: bool = True
    game_id: Optional[str] = None
    day_words: Sequence[str] = field(default_factory=tuple)
    next_game: Optional["GameContext"] = None


# ------------------------------- helpers ------------------------------- #


def _newest(reports: Iterable[Report], source: str) -> Optional[Report]:
    mine = [r for r in reports if r.source == source]
    if not mine:
        return None
    if source in SNAPSHOT_SOURCES:
        # A player ESPN drops and re-lists under the same note is listed again,
        # though the note's own date is older than the drop.
        return max(mine, key=lambda r: r.observed_at)
    return max(mine, key=lambda r: (r.when, r.observed_at))


def names_game_day(text: str, written_at: Optional[datetime], game: GameContext) -> bool:
    """Whether `text` points at this game rather than some later one.

    The game's weekday names it; so does the opponent, unless the blurb names
    another weekday instead (the second game of a two-game series).
    """
    lowered = text.lower()
    written_on = written_at.astimezone(ET).date() if written_at is not None else None
    weekday = game.game_date.strftime("%A").lower()
    in_week = written_on is None or 0 <= (game.game_date - written_on).days <= _WEEKDAY_WINDOW_DAYS
    named_days = {d for d in _WEEKDAYS if re.search(rf"\b{d}\b", lowered)}
    if in_week and weekday in named_days:
        return True
    if in_week and not named_days and any(
        w and re.search(rf"\b{re.escape(w.lower())}\b", lowered) for w in game.day_words
    ):
        return True
    if written_on == game.game_date:
        return any(re.search(rf"\b{w}\b", lowered) for w in _SAME_DAY_WORDS)
    return False


def blurb_status(text: Optional[str], written_at: Optional[datetime], game: GameContext) -> Optional[str]:
    """The status a blurb gives this game, or None when it gives it none.

    He won't play it: out, first. Otherwise the sentences that use a status
    word decide, the last one that gives this game a status winning. Within a
    sentence each status speaks for the day named after it, up to the next
    status ("doubtful for Tuesday's game but probable for Thursday's" is
    doubtful on Tuesday; "downgraded from questionable to doubtful for Friday's
    game" is doubtful). A sentence whose statuses name no day of their own
    gives its last status to the day it names ("Against the Knicks on Tuesday,
    he's questionable."). When no status sentence names any day or opponent,
    the whole blurb says which game ("Martin (ankle) is questionable." under a
    blurb that names Friday), unless the status sentence names another team. A
    status word for another game, or one in a blurb too old to name this one,
    is None.
    """
    if not text:
        return None
    if _WONT_PLAY.search(text) and names_game_day(ruling_sentences(text, game), written_at, game):
        return "out"
    sentences = [(part, found) for part in _SENTENCE_END.split(text) if (found := _status_words(part))]
    dated = [(part, found) for part, found in sentences if _names_a_day(part, game)]
    for part, found in reversed(dated):
        status = _sentence_status(part, found, written_at, game)
        if status is not None:
            return status
    undated = [found for part, found in sentences if not _names_another_team(part, game)]
    if undated and not dated and names_game_day(text, written_at, game):
        return undated[-1][-1][0]
    return None


def _names_another_team(text: str, game: GameContext) -> bool:
    """Whether `text` names a team other than this game's opponent ("doubtful against
    Boston" is about the Boston game). Names are matched as written, capitalized."""
    mine = set(game.day_words)
    return any(
        word not in mine and re.search(rf"\b{re.escape(word)}\b", text)
        for words in TEAM_WORDS.values() for word in words
    )


def _sentence_status(
    sentence: str, found: Sequence[tuple[str, int]], written_at: Optional[datetime], game: GameContext,
) -> Optional[str]:
    """The status one sentence (which names a day) gives this game. `found` is its
    statuses with where each starts; each runs until the next."""
    spans = [
        (status, sentence[start:(found[i + 1][1] if i + 1 < len(found) else len(sentence))])
        for i, (status, start) in enumerate(found)
    ]
    own_day = [(status, span) for status, span in spans if _names_a_day(span, game)]
    if not own_day:
        return found[-1][0] if names_game_day(sentence, written_at, game) else None
    for status, span in reversed(own_day):
        if names_game_day(span, written_at, game):
            return status
    return None


def _status_words(sentence: str) -> list[tuple[str, int]]:
    """The statuses a sentence gives, in order, with where each starts; recaps left out."""
    return [
        (_GAME_STATUS_WORDS[m.group(1).lower()], m.start())
        for m in _GAME_STATUS.finditer(sentence)
        if not _RECAP_BEFORE.search(sentence[:m.start()])
    ]


def ruling_sentences(text: str, game: GameContext) -> str:
    """The part of a blurb that says which game he will miss.

    A Rotowire note often recaps the game just played before it rules him out of
    the next one ("...in Monday's loss to Minnesota. He won't play Tuesday
    against Toronto"), so the whole blurb names both games. The sentences with
    the won't-play wording decide, when they name any day or opponent at all;
    a bare "He will not play." leaves the whole blurb to say which game.
    """
    ruling = " ".join(part for part in _SENTENCE_END.split(text) if _WONT_PLAY.search(part))
    return ruling if ruling and _names_a_day(ruling, game) else text


def _names_a_day(text: str, game: GameContext) -> bool:
    lowered = text.lower()
    words = (*_WEEKDAYS, *_SAME_DAY_WORDS, *(w.lower() for w in game.day_words if w))
    return any(re.search(rf"\b{re.escape(w)}\b", lowered) for w in words)


def team_day_words(tricode: Optional[str]) -> tuple[str, ...]:
    """The words that name `tricode` in a blurb, for GameContext.day_words."""
    return TEAM_WORDS.get(tricode or "", ())


def espn_injuries_status(report: Report, game: GameContext) -> str:
    """ESPN's injury list says Out or Day-To-Day; turn that into a status for this game.

    On a date his team is off, the game is his next one (`GameContext.next_game`).
    Out stands until ESPN's return date reaches the game; from then on, like
    Day-To-Day, he is in between until the blurb names his status for it.
    """
    return espn_injuries_claim(report, game)[0]


def espn_injuries_claim(report: Report, game: GameContext) -> tuple[str, bool]:
    """`espn_injuries_status`, and whether ESPN's list speaks for this game: an Out
    that runs through it, or a note that names its status. A bare Day-To-Day, and
    a player the list stopped naming, say how he is, not what he is for the game."""
    game = game.next_game if not game.has_game and game.next_game is not None else game
    # A note ESPN gives no date has only the time it was polled, which is new at
    # every date's first poll: nothing to weigh it by against a source that does
    # say when it spoke, so it never speaks for the game ahead of one.
    dated = report.source_time is not None
    status = report.status
    if status == "out":
        if report.expected_return is None or report.expected_return > game.game_date:
            return "out", dated
        status = "day_to_day"          # ESPN expects him back by then
    if status in ("day_to_day", "questionable"):
        named = blurb_status(report.detail, report.source_time, game)
        return (named, dated) if named is not None else (status, False)
    return status, False


def _verdict_from(report: Report, status: str, game: GameContext, *, final: bool = False) -> Verdict:
    return Verdict(
        verdict=status,
        decided_by=report.source,
        final=final,
        game_id=report.game_id or game.game_id,
        reason=report.reason,
        detail=report.detail,
        expected_return=report.expected_return,
        confidence=report.confidence if report.confidence is not None else CONFIDENCE.get(report.source),
    )


# ------------------------------- public API ------------------------------- #


def resolve(reports: Sequence[Report], game: GameContext) -> Optional[Verdict]:
    """The verdict for one (player, game_date), or None when there is nothing to say."""
    box = _newest(reports, "nba_boxscore")
    if box is not None and box.status in ("inactive", "active"):
        return _verdict_from(box, "out" if box.status == "inactive" else "available", game, final=True)

    said: list[tuple[datetime, int, Verdict]] = []     # what speaks for this game: when, rank, verdict
    fallback: Optional[Verdict] = None
    for rank, source in enumerate(SOURCE_RANK[1:]):
        report = _newest(reports, source)
        if report is None:
            continue
        if source == "espn_injuries":
            status, for_game = espn_injuries_claim(report, game)
        else:
            status, for_game = report.status, source in GAME_SOURCES
        if status not in VERDICTS:
            continue
        if for_game:
            said.append((report.when, -rank, _verdict_from(report, status, game)))
        elif fallback is None:
            fallback = _verdict_from(report, status, game)
    verdict = max(said, key=lambda s: s[:2])[2] if said else fallback

    fantasy = _newest(reports, "espn_fantasy")
    if fantasy is not None and fantasy.status == "out" and (verdict is None or verdict.verdict != "out"):
        verdict = _verdict_from(fantasy, "out", game)

    if verdict is None:
        return None
    if not game.has_game:
        return replace(verdict, game_id=None)
    return verdict


def should_record(latest: Optional[Report], new: Report) -> bool:
    """Append `new` to the report log only when it says something that source's
    latest row for the player and date did not: its status, reason, wording or
    return date.

    The wording counts because the ruling can live there: ESPN keeps a player
    Day-To-Day with the same body part while his note changes from "is
    questionable for Tuesday" to "won't play Tuesday", and only the stored note
    lets `espn_injuries_status` see that. The return date counts because it
    turns an ESPN Out into questionable once it reaches the game, and the
    verdict row carries it. A source's wording changes when it writes a new
    note, so a quiet poll still writes nothing.
    """
    if latest is None:
        return True
    return (
        (latest.status, latest.reason, latest.detail, latest.expected_return)
        != (new.status, new.reason, new.detail, new.expected_return)
    )


@dataclass(frozen=True)
class StoredVerdict:
    """The current nba.player_availability row, as far as `next_row` cares."""

    verdict: str
    previous_verdict: Optional[str]
    changed_at: datetime


def next_row(
    current: Optional[StoredVerdict],
    new: Verdict,
    now: datetime,
    *,
    verdict_at_previous_game: Optional[str] = None,
    previous_game_changed_at: Optional[datetime] = None,
    written_ahead: bool = False,
) -> tuple[dict, bool]:
    """The verdict row's new values, and whether `verdict` changed.

    `previous_verdict` is the verdict before the last change on the same date,
    else the player's verdict at his previous game; `changed_at` moves only when
    the verdict value moves. A change in reason or detail alone is an update,
    never a change.

    A date's first row changes the verdict only when it differs from the one at
    his previous game, which is `available` when that is unknown (no row there:
    nothing listed him). A player ESPN has had out all week is not news at the
    6 AM rollover, so his new row keeps the time his verdict last moved
    (`previous_game_changed_at`) and the reactor never hears of it.

    `written_ahead`: `current` was written before its date began, from the
    NBA's report the evening before, and nobody has been told. The date's first
    look at it is read as the date's first row, so a player the report ruled out
    overnight is news at the rollover as he would be from any other source. The
    row keeps the time the report said so when that is its last move.
    """
    row = {
        "game_id": new.game_id,
        "verdict": new.verdict,
        "final": new.final,
        "decided_by": new.decided_by,
        "reason": new.reason,
        "detail": new.detail,
        "expected_return": new.expected_return,
        "confidence": new.confidence,
        "updated_at": now,
    }
    if current is None or written_ahead:
        changed = new.verdict != (verdict_at_previous_game or "available")
        changed_at = now if changed or previous_game_changed_at is None else previous_game_changed_at
        if changed and current is not None and current.verdict == new.verdict and (
            previous_game_changed_at is None or current.changed_at > previous_game_changed_at
        ):
            changed_at = current.changed_at
        return {**row, "previous_verdict": verdict_at_previous_game, "changed_at": changed_at}, changed
    if current.verdict != new.verdict:
        return {**row, "previous_verdict": current.verdict, "changed_at": now}, True
    return {**row, "previous_verdict": current.previous_verdict, "changed_at": current.changed_at}, False


def is_reaction_event(changed: bool, verdict: str) -> bool:
    """A verdict change the late-scratch reactor should hear about (the caller also
    checks that the game has not tipped)."""
    return changed and verdict in REACTION_VERDICTS


# ------------------------------- feed vocabulary ------------------------------- #


def fantasy_status(injured: bool, injury_status: Optional[str]) -> Optional[str]:
    """ESPN fantasy's word for a player as a report status, or None for a word we
    do not know. `injuryStatus` decides; without one, the `injured` flag does."""
    if injury_status:
        return FANTASY_STATUSES.get(str(injury_status).strip().upper())
    return "out" if injured else "available"


@dataclass(frozen=True)
class BoxPlayer:
    """One player on a live box score's list, as an availability report says it."""

    player_id: int                 # the NBA id (personId)
    team: Optional[str]            # NBA tricode
    status: str                    # inactive | active
    reason: Optional[str]          # notPlayingReason: INACTIVE_INJURY, DND_ILLNESS, DNP_COACH, ...
    detail: Optional[str]          # notPlayingDescription: "Left Knee; Soreness"
    played: bool = False           # has been on the floor (`played` "1", or any seconds)

    @property
    def coach_dnp(self) -> bool:
        """Dressed and available, and the coach kept him on the bench."""
        return (self.reason or "").upper().startswith(_BOX_COACH_REASON)


def boxscore_tipped(game: Mapping) -> bool:
    """Whether the box score's game is under way or over (gameStatus 2 or 3)."""
    try:
        return int(game.get("gameStatus") or 1) >= 2
    except (TypeError, ValueError):
        return False


def boxscore_players(game: Mapping) -> list[BoxPlayer]:
    """Every listed player of a cdn.nba.com live box score (`game`), home then away.

    INACTIVE is out, and so is a player on the active list who did not dress, is
    not with the team or is out hurt (DND_*, NWT_*, DNP_INJURY, ...). So is one
    listed with a `notPlayingDescription` and no coach's reason: the description
    only says why a player is not playing. Teams must dress 13, so the active list
    carries hurt players; in the first dark week (Nov 4-9) Capela and Adams were
    listed ACTIVE for every Houston game they sat, with "Right Ankle Sprain" and
    "Right Soleus Strain" and no reason. The rest are active; a coach's DNP was
    available. `played` says whether he has been on the floor yet. What an ACTIVE
    means before he has is the caller's call.
    """
    players: list[BoxPlayer] = []
    for side in ("homeTeam", "awayTeam"):
        team = game.get(side) or {}
        tricode = team.get("teamTricode") or None
        for entry in team.get("players") or []:
            try:
                player_id = int(entry.get("personId"))
            except (TypeError, ValueError):
                continue
            reason = str(entry.get("notPlayingReason") or "").strip() or None
            detail = str(entry.get("notPlayingDescription") or "").strip() or None
            coach = reason is not None and reason.upper().startswith(_BOX_COACH_REASON)
            out = (
                str(entry.get("status") or "").strip().upper() == "INACTIVE"
                or (reason or "").upper().startswith(_BOX_OUT_REASONS)
                or (detail is not None and not coach)
            )
            stats = entry.get("statistics") or {}
            played = str(entry.get("played") or "").strip() == "1" or seconds_played(
                stats.get("minutes") or stats.get("minutesCalculated")
            ) > 0
            players.append(BoxPlayer(
                player_id=player_id,
                team=tricode,
                status="inactive" if out and not played else "active",
                reason=reason,
                detail=detail,
                played=played,
            ))
    return players
