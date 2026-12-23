"""
The Availability page's news claims: the news reader's answers, graded.

The news-claims pipeline (pipelines/news_claims.py) asks a decision model, Jev,
what each stored news item says about a player's next game, and keeps every
answer in nba.news_claims. This is where those answers are judged: it is what
the reader's two floors were set from, and what says whether the claims should
go on moving verdicts (they do since 2026-12-11; `summary.live`). It reads the
answers themselves, never the report log, so it grades the same way with the
reader live or in shadow. One reading is one item about one player, against
the game the item was read for:

    the claim      the status Jev gave, when both floors are met (`claim_of`)
    our reader     what the resolver's own regular expressions read from the
                   same words (`blurb_status`, stored beside the answer)
    the result     whether he played: a line in nba.player_game_stats for the
                   game, as on the rest of the page
    the report     when we first read the NBA's injury report giving him the
                   claim's word for that game

A status is right or wrong by the way its word leans (`grade`): out and doubtful
lean toward sitting, probable and available toward playing. Questionable leans
neither way and is never right or wrong; the page shows how often each word's
players played instead. A healthy player a coach did not use reads as a wrong
"available": rare among the players news is written about, and counted as it
fell.

The two readers are compared reading by reading: where both gave a status and
it was the same, where they differed, and where only one read anything. That
last pair is what the model is for (words our expressions do not know) and what
it risks (a status our reader was right to leave alone).

The report's lead is `report_at` minus the time we stored the item, for a claim
whose item we had before the tip: positive when the news said it first. The
reader asks within the tick that stores an item, so the item's time is the
claim's; a reading stored later than that (the first run's backlog, a run after
an outage) is still timed from its item. Only game dates the report was read
for count, only what the report said before the tip, and a claim the report
never gave the same word is counted apart. A game with no start time yet has
no "before the tip" to hold either side to, so its claims get no lead until
nba.games has one; they are graded all the same.

The floors table says what the claims would have been at other floors for
`states_status`, the status's own floor kept, from the stored probabilities:
nothing is asked again.

Blocking DB: call `build_news_claims_scorecard` through `run_in_db_thread`.
"""

from __future__ import annotations

import statistics
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Mapping, Optional, Sequence

from cv_core.nba_calendar import nba_date_et
from core.settings import settings
from db.base import db
from cv_core.db.models.nba import Game
from pipelines.news_claims import month_spend, table_ready
from pipelines.transformers.availability import ET
from pipelines.transformers.news_claims import STATES_MIN, STATUS_MIN, STATUSES, Reading, claim_of, grade
from schemas.news_claims import (
    NewsClaimAgreementRow,
    NewsClaimCall,
    NewsClaimFloor,
    NewsClaimsScorecard,
    NewsClaimsSummary,
    NewsClaimSource,
    NewsClaimTally,
    NewsClaimWord,
)
from services.availability_scorecard import MAX_DAYS, PLAYED_SQL, _players

REPORT = "nba_report"
AGREEMENTS = ("same", "differ", "jev_only", "resolver_only", "neither")
# The floors for states_status the page compares, the reader's own among them.
FLOORS = tuple(sorted({0.5, 0.6, 0.7, 0.8, 0.9, STATES_MIN}))
# Readings sent to the page, newest first. The summary counts every one.
CALLS_LIMIT = 1000
HEADLINE_CHARS = 240

READINGS_SQL = """
    SELECT c.news_item_id, c.player_id, c.game_date, c.game_id, c.claimed_at, c.created_at,
           c.states_status, c.status, c.confidence, c.probabilities, c.blurb_status,
           c.input_tokens, c.cost_usd, i.source, i.headline, i.url, i.fetched_at
    FROM nba.news_claims c
    JOIN nba.news_items i ON i.id = c.news_item_id
    WHERE c.game_date >= %s
    ORDER BY c.created_at DESC, c.id DESC
"""
# The report's rows about a game, oldest first: a row is written when a player's
# line changes, so the first with a word is when the report first gave him it.
REPORT_SQL = """
    SELECT player_id, game_date, status, observed_at
    FROM nba.availability_reports
    WHERE source = %s AND game_date >= %s
    ORDER BY observed_at, id
"""


def _aware(value: Optional[datetime]) -> Optional[datetime]:
    if value is None or value.tzinfo is not None:
        return value
    return value.replace(tzinfo=timezone.utc)


# ------------------------------- the grading (pure) ------------------------------- #


@dataclass(frozen=True)
class Stored:
    """One row of nba.news_claims with its item's own columns, as read."""

    news_item_id: int
    player_id: int
    game_date: date
    game_id: str
    written_at: datetime
    read_at: datetime
    fetched_at: datetime
    reading: Reading
    resolver: Optional[str]
    source: str
    headline: str
    url: Optional[str] = None
    input_tokens: int = 0
    cost_usd: float = 0.0

    @property
    def refused(self) -> bool:
        return not self.reading.answered


def agreement(claim: Optional[str], resolver: Optional[str]) -> str:
    """How the model's claim and our reader's status stand to each other."""
    if claim and resolver:
        return "same" if claim == resolver else "differ"
    if claim:
        return "jev_only"
    return "resolver_only" if resolver else "neither"


def first_said(report: Sequence[tuple[str, datetime]], status: str,
               before: Optional[datetime] = None) -> Optional[datetime]:
    """When the report (its rows about one player and game, oldest first) first gave
    `status`, ahead of `before` (the tip: a row read after it told nobody anything)."""
    return next((at for word, at in report if word == status and (before is None or at < before)), None)


def had_before_tip(fetched_at: datetime, tip: Optional[datetime]) -> bool:
    """Whether we held the item before its game's tip: what a claim needs to be timed
    against the report. An unknown tip is no: nothing says the item, or the report's
    row, came ahead of the game."""
    return tip is not None and fetched_at < tip


def _clip(text: str, limit: int = HEADLINE_CHARS) -> str:
    text = " ".join((text or "").split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def score_reading(
    stored: Stored,
    *,
    played: Optional[bool],
    tip: Optional[datetime],
    report: Optional[Sequence[tuple[str, datetime]]],
    name: str,
    team: Optional[str] = None,
) -> NewsClaimCall:
    """One reading as the page shows it.

    `played` is the result (None until the game's stats are in). `report` is the
    NBA report's rows about him for the game, oldest first, or None when the
    report was not read for that date at all.
    """
    reading = stored.reading
    claim = claim_of(reading)
    in_time = had_before_tip(stored.fetched_at, tip)
    report_at = first_said(report, claim, tip) if claim and report is not None and in_time else None
    # Kept whole: the summary reads who was first from its sign, and a few seconds
    # either way would round to a tie. The page rounds what it prints.
    lead = (report_at - stored.fetched_at).total_seconds() / 60 if report_at else None
    return NewsClaimCall(
        news_item_id=stored.news_item_id,
        player_id=stored.player_id,
        name=name,
        team=team,
        game_date=stored.game_date,
        game_id=stored.game_id,
        tip=tip.astimezone(timezone.utc) if tip else None,
        source=stored.source,
        headline=_clip(stored.headline),
        url=stored.url,
        written_at=stored.written_at,
        read_at=stored.read_at,
        states_status=reading.states_status,
        status=reading.status,
        chance=(reading.probabilities or {}).get(reading.status) if reading.status else None,
        claim=claim,
        resolver=stored.resolver,
        agreement=agreement(claim, stored.resolver),
        played=played,
        grade=grade(claim, played),
        resolver_grade=grade(stored.resolver, played),
        report_at=report_at,
        lead_minutes=lead,
    )


def tally(grades: Iterable[Optional[str]]) -> NewsClaimTally:
    """Right, wrong, open and pending over the statuses given (None = no status)."""
    counts = {"right": 0, "wrong": 0, "open": 0, "pending": 0}
    for given in grades:
        if given:
            counts[given] += 1
    decided = counts["right"] + counts["wrong"]
    return NewsClaimTally(read=sum(counts.values()), **counts, accuracy=counts["right"] / decided if decided else None)


def _floors(readings: Sequence[tuple[Reading, Optional[bool]]]) -> list[NewsClaimFloor]:
    rows = []
    for floor in FLOORS:
        counted = tally(grade(claim, played) for reading, played in readings
                        if (claim := claim_of(reading, states_min=floor)))
        rows.append(NewsClaimFloor(
            states_min=floor, current=floor == STATES_MIN, claims=counted.read,
            right=counted.right, wrong=counted.wrong, accuracy=counted.accuracy,
        ))
    return rows


def summarize(
    calls: Sequence[NewsClaimCall],
    readings: Sequence[tuple[Reading, Optional[bool]]],
    *,
    report_covered: int = 0,
    input_tokens: int = 0,
    cost_usd: float = 0.0,
    month_spent_usd: float = 0.0,
    month_cap_usd: float = 0.0,
    live: bool = False,
) -> NewsClaimsSummary:
    """The page's counts. `readings` is each call's stored answer with its result,
    in the calls' order: the floors are drawn again from the answers themselves."""
    claims = sum(1 for call in calls if call.claim)
    refused = sum(1 for reading, _ in readings if not reading.answered)

    by_agreement: dict[str, list[NewsClaimCall]] = {key: [] for key in AGREEMENTS}
    by_source: dict[str, list[NewsClaimCall]] = defaultdict(list)
    for call in calls:
        by_agreement[call.agreement].append(call)
        by_source[call.source].append(call)

    words = []
    for status in STATUSES:
        mine = [call for call in calls if call.claim == status]
        graded = [call for call in mine if call.played is not None]
        played = sum(1 for call in graded if call.played)
        words.append(NewsClaimWord(
            status=status, claims=len(mine), graded=len(graded), played=played,
            play_share=played / len(graded) if graded else None,
        ))

    leads = [call.lead_minutes for call in calls if call.lead_minutes is not None]
    return NewsClaimsSummary(
        readings=len(calls),
        claims=claims,
        no_claim=len(calls) - claims - refused,
        refused=refused,
        jev=tally(call.grade for call in calls),
        resolver=tally(call.resolver_grade for call in calls),
        agreements=[
            NewsClaimAgreementRow(
                agreement=key, readings=len(rows),
                jev=tally(call.grade for call in rows), resolver=tally(call.resolver_grade for call in rows),
            )
            for key, rows in by_agreement.items()
        ],
        words=words,
        sources=[
            NewsClaimSource(
                source=source, readings=len(rows),
                jev=tally(call.grade for call in rows), resolver=tally(call.resolver_grade for call in rows),
            )
            for source, rows in sorted(by_source.items(), key=lambda pair: (-len(pair[1]), pair[0]))
        ],
        floors=_floors(readings),
        report_covered=report_covered,
        report_matched=len(leads),
        news_first=sum(1 for lead in leads if lead > 0),
        report_first=sum(1 for lead in leads if lead <= 0),
        median_lead_minutes=round(statistics.median(leads), 1) if leads else None,
        input_tokens=input_tokens,
        cost_usd=round(cost_usd, 8),
        month_spent_usd=round(month_spent_usd, 6),
        month_cap_usd=month_cap_usd,
        states_min=STATES_MIN,
        status_min=STATUS_MIN,
        live=live,
    )


# ------------------------------- the reads ------------------------------- #


def _stored(row: Sequence) -> Stored:
    (news_item_id, player_id, game_date, game_id, claimed_at, created_at, states_status, status, confidence,
     probabilities, blurb_status, input_tokens, cost_usd, source, headline, url, fetched_at) = row
    return Stored(
        news_item_id=news_item_id, player_id=player_id, game_date=game_date, game_id=game_id,
        written_at=_aware(claimed_at), read_at=_aware(created_at), fetched_at=_aware(fetched_at),
        reading=Reading(
            states_status=states_status, status=status, confidence=confidence,
            probabilities=dict(probabilities) if isinstance(probabilities, Mapping) else None,
        ),
        resolver=blurb_status, source=source, headline=headline or "", url=url,
        input_tokens=int(input_tokens or 0), cost_usd=float(cost_usd or 0.0),
    )


def _tips(game_ids: set[str]) -> dict[str, Optional[datetime]]:
    """Each game's tip, or None while nba.games has no start time for it. Blocking DB."""
    if not game_ids:
        return {}
    rows = Game.select(Game.game_id, Game.game_date, Game.start_time_et).where(Game.game_id.in_(sorted(game_ids)))
    return {
        g.game_id: datetime.combine(g.game_date, g.start_time_et, tzinfo=ET) if g.start_time_et else None
        for g in rows
    }


def _empty(days: int, since: date, until: date, now: datetime, month_spent_usd: float = 0.0) -> NewsClaimsScorecard:
    return NewsClaimsScorecard(
        days=days, since=since, until=until, generated_at=now, available=False,
        summary=summarize([], [], month_spent_usd=month_spent_usd,
                          month_cap_usd=settings.news_claims_monthly_cap_usd, live=settings.news_claims_live),
        calls=[], calls_limit=CALLS_LIMIT,
    )


def build_news_claims_scorecard(days: int = 7, now: Optional[datetime] = None) -> NewsClaimsScorecard:
    """The readings about the last `days` game dates, today's included, and about the games still ahead."""
    days = max(1, min(days, MAX_DAYS))
    now = now or datetime.now(timezone.utc)
    until = nba_date_et(now)
    since = until - timedelta(days=days - 1)
    if not table_ready():
        return _empty(days, since, until, now)

    rows = [_stored(row) for row in db.execute_sql(READINGS_SQL, (since,)).fetchall()]
    if not rows:
        return _empty(days, since, until, now, month_spend(now))

    last_day = max(row.game_date for row in rows)
    lines: dict[str, set[int]] = defaultdict(set)
    for game_id, player_id in db.execute_sql(PLAYED_SQL, (since, last_day)).fetchall():
        lines[game_id].add(player_id)
    tips = _tips({row.game_id for row in rows})
    names, teams = _players({row.player_id for row in rows})

    report: dict[tuple[int, date], list[tuple[str, datetime]]] = defaultdict(list)
    report_dates: set[date] = set()
    for player_id, game_date, status, observed_at in db.execute_sql(REPORT_SQL, (REPORT, since)).fetchall():
        report[(player_id, game_date)].append((status, _aware(observed_at)))
        report_dates.add(game_date)

    calls: list[NewsClaimCall] = []
    readings: list[tuple[Reading, Optional[bool]]] = []
    covered = 0
    for row in rows:
        tip = tips.get(row.game_id)
        stats = lines.get(row.game_id)
        # Nothing is graded before the tip, or before the game's stats say who played
        played = None if stats is None or (tip is not None and now < tip) else row.player_id in stats
        watched = row.game_date in report_dates
        call = score_reading(
            row, played=played, tip=tip,
            report=report.get((row.player_id, row.game_date), ()) if watched else None,
            name=names.get(row.player_id, str(row.player_id)), team=teams.get(row.player_id),
        )
        if call.claim and watched and had_before_tip(row.fetched_at, tip):
            covered += 1
        calls.append(call)
        readings.append((row.reading, played))

    return NewsClaimsScorecard(
        days=days,
        since=since,
        until=until,
        generated_at=now,
        available=True,
        summary=summarize(
            calls, readings,
            report_covered=covered,
            input_tokens=sum(row.input_tokens for row in rows),
            cost_usd=sum(row.cost_usd for row in rows),
            month_spent_usd=month_spend(now),
            month_cap_usd=settings.news_claims_monthly_cap_usd,
            live=settings.news_claims_live,
        ),
        calls=calls[:CALLS_LIMIT],
        calls_limit=CALLS_LIMIT,
    )
