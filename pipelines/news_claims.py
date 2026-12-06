"""
News claims pipeline, in shadow: what each stored news item says about a
player's next game, as a decision model reads it.

James (2026-12-05): news often comes before the NBA's official report, so a
verdict should be able to move on news first; try a structured decision model
such as Jev for reading it. The news feed (pipelines/news_feed.py) already
stores the items. This asks Jev (TypeSafe's "System One" model, through
OpenRouter: services/jev_client.py) two questions about each one and each
player it is about: does the text say whether he plays his team's next game,
and which of the NBA report's five words does it give him for it
(pipelines/transformers/news_claims.py has the questions and how an answer is
read). Every answer is a row of nba.news_claims.

**In shadow: nothing reads that table into a verdict.** The resolver already
knows the `news_claim` source and weighs it by time against the report, but no
row of that source is written. The table is the record the claims can be
graded from, against who played and against the resolver's own reading of the
same text (`blurb_status`), before any of it is let near a lineup.

**It spends money**, a little: each request is billed for its input, about 400
tokens at $0.042 a million when this was written, so a few hundredths of a
cent per hundred items. Three things bound it: no OpenRouter key, no call
(`OPENROUTER_API_KEY`; `NEWS_CLAIMS_ENABLED=false` stops it with the key in
place); at most `news_claims_max_per_run` requests a run; and nothing is asked
once the calendar month's requests have cost `news_claims_monthly_cap_usd`
(summed from the rows, which keep what each request cost). An answer that
comes without its cost is counted as `UNKNOWN_COST_USD`, several times a usual
request, so a change in the API's shape cannot quietly switch the cap off.

It has no cron job of its own: the news trigger starts it in the background
after each feed run that leaves something unread (`idle_reason`), so an item is
read within the tick that stored it.

One run:

1. The unread: stored items of the kinds that can say whether a player plays
   (injury, availability, lineup), fetched in the last
   `news_claims_lookback_hours`, with each player they are linked to, where
   that pair has no row yet. Newest first. A roundup that names more than
   `MAX_PLAYERS` players is left out: it is not a note about anyone.
2. The game: his team's first game still ahead when the item was written
   (`claimed_at`: its published time, else when we fetched it). A player with
   no team, or a team with no game in the next eight days, is not asked about,
   and is passed over however many there are: the unread are read a page at a
   time until a run has its fill or none are left.
3. The request, one per (item, player), one after another. The first that
   fails ends the run: a bad key, no credits and a provider that is down would
   fail the rest the same way, and the next run asks again. Nothing is stored
   for a request that failed. When the provider refused the account itself (a
   key it does not know, nothing left to spend, a key not allowed the model),
   the news trigger starts no run for `HOLD_AFTER_REFUSAL`: see `hold`.
4. The row, written as soon as its answer is in: the answers as given, the
   resolver's own reading of the text, the model that answered and what the
   request cost.

Counters: records = rows written. Skipped = a pair not asked this run (the run
ended on a failed request, ran out of time, or the month's cap was reached).
Failed = the request that could not be made.
"""

from __future__ import annotations

import time as clock
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Optional

from core.settings import settings
from db.base import db
from db.models.nba import Game, NewsClaim, Player
from pipelines.availability import NEXT_GAME_REACH
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.transformers.availability import ET
from pipelines.transformers.news_claims import (
    CLAIM_KINDS,
    QUESTIONS,
    Reading,
    TeamGame,
    claim_of,
    next_game,
    read_answers,
    resolver_reading,
    state_for,
)
from services.jev_client import Decision, jev_client_from_settings

NAME = "news_claims"

# An item naming more players than this is a roundup, not a note about one of them.
MAX_PLAYERS = 4
# Seconds a run may spend asking (its timeout is 180); what is left waits for the next run.
ASK_BUDGET_SECONDS = 120
# Unread pairs read from the table at a time. A pair whose team has no game in the days
# ahead stays unread for as long as its item is in the lookback, so the newest page can
# hold none worth asking about while an older one does.
PAGE = 60

# What a request is counted as when its answer does not say what it cost: about five
# usual requests (400 tokens at $0.042 a million is $0.000017), so the month's cap errs
# toward stopping early. The run says how many it counted this way.
UNKNOWN_COST_USD = 0.0001

# The answers that refuse the account and not the request: a key the provider does not
# know (401), an account with nothing left to spend (402), a key not allowed the model
# (403). Every request is refused the same way until someone changes that.
ACCOUNT_REFUSALS = frozenset({401, 402, 403})
# How long the news trigger then starts no run, in place of one refused request and one
# partial run every five minutes for as long as it takes someone to notice.
HOLD_AFTER_REFUSAL = timedelta(minutes=30)

# The table is the backend's (migration 0062); until that has run, nothing is asked
TABLE_SQL = "SELECT to_regclass('nba.news_claims') IS NOT NULL"
# A player with no team has no game to be asked about, so he never comes up here.
UNREAD_SQL = """
    SELECT i.id, i.source, i.headline, i.body, i.published_at, i.fetched_at, l.player_id, p.team_id
    FROM nba.news_items i
    JOIN nba.news_item_players l ON l.news_item_id = i.id
    JOIN nba.player_profiles p ON p.player_id = l.player_id AND p.team_id IS NOT NULL
    LEFT JOIN nba.news_claims c ON c.news_item_id = i.id AND c.player_id = l.player_id
    WHERE i.fetched_at >= %s
      AND i.kind = ANY(%s)
      AND c.id IS NULL
      AND (SELECT count(*) FROM nba.news_item_players n WHERE n.news_item_id = i.id) <= %s
    ORDER BY i.fetched_at DESC, i.id DESC, l.player_id
    LIMIT %s OFFSET %s
"""
MONTH_SPEND_SQL = "SELECT COALESCE(SUM(cost_usd), 0) FROM nba.news_claims WHERE created_at >= %s"


def _aware(value: Optional[datetime]) -> Optional[datetime]:
    if value is None or value.tzinfo is not None:
        return value
    return value.replace(tzinfo=timezone.utc)


@dataclass(frozen=True)
class Ask:
    """One (item, player) to ask about, with the game the item is read against."""

    news_item_id: int
    player_id: int
    player: str
    team: str
    source: str
    headline: str
    body: Optional[str]
    claimed_at: datetime
    game: TeamGame

    @property
    def state(self) -> dict[str, str]:
        return state_for(player=self.player, team=self.team, game=self.game, written_at=self.claimed_at,
                         headline=self.headline, body=self.body)


@dataclass
class _Hold:
    until: Optional[datetime] = None
    reason: Optional[str] = None


# In the process, like the availability job's last report stamp: a deploy starts with
# none, which is right, since a new key arrives as one.
_hold = _Hold()


def hold(reason: str, now: datetime) -> datetime:
    """Keep the news trigger from starting a run for a while after the provider refused
    the account (`reason`: the failed request's own, such as http_402). Returns when it
    ends. A run someone forces is not held, and its first answer ends the hold."""
    _hold.until = now + HOLD_AFTER_REFUSAL
    _hold.reason = reason
    return _hold.until


def release() -> None:
    """End the hold: the provider answered a request."""
    _hold.until = None
    _hold.reason = None


def held(now: datetime) -> Optional[str]:
    """The refusal the reader is holding off after, or None when it is not."""
    if _hold.until is None or now >= _hold.until:
        return None
    return _hold.reason


def table_ready() -> bool:
    """Whether nba.news_claims exists yet. Blocking DB."""
    return bool(db.execute_sql(TABLE_SQL).fetchone()[0])


def month_start(now: datetime) -> datetime:
    return datetime(now.year, now.month, 1, tzinfo=timezone.utc)


def month_spend(now: datetime) -> float:
    """What this calendar month's (UTC) requests have cost, in dollars. Blocking DB."""
    return float(db.execute_sql(MONTH_SPEND_SQL, (month_start(now),)).fetchone()[0] or 0.0)


def _schedules(since: date, until: date) -> dict[str, list[TeamGame]]:
    """Each team's games between two dates, in order. Blocking DB."""
    schedules: dict[str, list[TeamGame]] = {}
    rows = (
        Game.select(Game.game_id, Game.game_date, Game.home_team, Game.away_team, Game.start_time_et)
        .where(Game.game_date.between(since, until))
        .order_by(Game.game_date, Game.game_id)
    )
    for g in rows:
        tip = datetime.combine(g.game_date, g.start_time_et, tzinfo=ET) if g.start_time_et else None
        for team, opponent, home in ((g.home_team_id, g.away_team_id, True), (g.away_team_id, g.home_team_id, False)):
            schedules.setdefault(team, []).append(TeamGame(g.game_id, g.game_date, opponent, home, tip))
    return schedules


def _with_a_game(rows) -> list[Ask]:
    """The pairs among `rows` whose team has a game ahead and in reach, in their order. Blocking DB."""
    if not rows:
        return []
    player_ids = sorted({row[6] for row in rows})
    names = {p.id: p.name for p in Player.select(Player.id, Player.name).where(Player.id.in_(player_ids))}
    written = [_aware(row[4]) or _aware(row[5]) for row in rows]
    first_day = min(written).astimezone(ET).date()
    last_day = max(written).astimezone(ET).date()
    schedules = _schedules(first_day, last_day + NEXT_GAME_REACH)

    asks: list[Ask] = []
    for (item_id, source, headline, body, _published, _fetched, player_id, team), claimed_at in zip(rows, written):
        game = next_game(schedules.get(team, ()), claimed_at)
        if game is None or game.game_date > claimed_at.astimezone(ET).date() + NEXT_GAME_REACH:
            continue
        asks.append(Ask(
            news_item_id=item_id, player_id=player_id, player=names.get(player_id, str(player_id)), team=team,
            source=source, headline=headline, body=body, claimed_at=claimed_at, game=game,
        ))
    return asks


def unread(now: datetime, limit: int) -> list[Ask]:
    """The (item, player) pairs to ask about, newest first, at most `limit`. The unread
    are read a page at a time until that many have a game to be asked against or none
    are left, so pairs without one never hide an older pair that has. Blocking DB."""
    if limit <= 0:
        return []
    since = now - timedelta(hours=max(1, settings.news_claims_lookback_hours))
    asks: list[Ask] = []
    offset = 0
    while len(asks) < limit:
        rows = db.execute_sql(UNREAD_SQL, (since, sorted(CLAIM_KINDS), MAX_PLAYERS, PAGE, offset)).fetchall()
        asks += _with_a_game(rows)
        if len(rows) < PAGE:
            break
        offset += PAGE
    return asks[:limit]


def idle_reason(now: Optional[datetime] = None) -> Optional[str]:
    """Why a run now would ask nothing, or None when there is something to ask:
    what the news trigger checks before it starts one. Blocking DB."""
    if not settings.news_claims_enabled:
        return "switched_off"
    if settings.openrouter_api_key is None or not settings.openrouter_api_key.get_secret_value().strip():
        return "no_key"
    now = now or datetime.now(timezone.utc)
    refusal = held(now)
    if refusal:
        return f"held_after_{refusal}"
    if not table_ready():
        return "table_missing"
    if month_spend(now) >= settings.news_claims_monthly_cap_usd:
        return "month_cap_reached"
    if not unread(now, 1):
        return "nothing_unread"
    return None


def store(ask: Ask, reading: Reading, decision: Decision, now: datetime, *, cost_usd: float,
          resolver_reads: Optional[str] = None, run_id=None) -> bool:
    """Write one answer's row, with what its request is counted as having cost.
    False when the pair already has one. Blocking DB."""
    return bool(NewsClaim.insert(
        news_item=ask.news_item_id,
        player=ask.player_id,
        game_date=ask.game.game_date,
        game_id=ask.game.game_id,
        claimed_at=ask.claimed_at,
        states_status=reading.states_status,
        status=reading.status,
        confidence=reading.confidence,
        probabilities=reading.probabilities,
        blurb_status=resolver_reads,
        model=(decision.model or "")[:64],
        input_tokens=decision.input_tokens,
        cost_usd=cost_usd,
        created_at=now,
        pipeline_run_id=run_id,
    ).on_conflict_ignore().execute())


class NewsClaimsPipeline(BasePipeline):
    """One run: ask Jev about every unread (item, player), store each answer."""

    config = PipelineConfig(
        name=NAME,
        display_name="News Claims",
        description="Asks a decision model (Jev) what each stored news item says about a player's next game; "
                    "in shadow, read by no verdict",
        target_table="nba.news_claims",
        category=PipelineCategory.SCHEDULED,
        trigger_slug="news-claims",
        cron_job="news",                # started in the background after a feed run that leaves something unread
        # The news trigger starts it only when there is something to ask; the dashboard's Run runs anyway.
        force_on_run=True,
        timeout_seconds=180,
    )

    def __init__(self):
        super().__init__()
        self.client = jev_client_from_settings()

    def execute(self, ctx: PipelineContext) -> None:
        now = datetime.now(timezone.utc)
        if not settings.news_claims_enabled or not self.client.enabled:
            ctx.log.info("news_claims_off", reason="switched_off" if self.client.enabled else "no_key")
            return
        if not table_ready():
            # A run forced before the backend's migration: idle, not a failure
            ctx.log.warning("news_claims_off", reason="table_missing")
            return
        cap = settings.news_claims_monthly_cap_usd
        spent = month_spend(now)
        if spent >= cap:
            ctx.log.warning("news_claims_month_cap_reached", spent_usd=round(spent, 6), cap_usd=cap)
            return

        asks = unread(now, settings.news_claims_max_per_run)
        outcomes: Counter = Counter()
        claims: Counter = Counter()
        agree = differ = 0
        cost = 0.0
        unpriced = 0
        tokens = 0
        model: Optional[str] = None
        stopped: Optional[str] = None
        started = clock.monotonic()
        for n, ask in enumerate(asks):
            if clock.monotonic() - started >= ASK_BUDGET_SECONDS:
                stopped = "over_time_budget"
            elif spent + cost >= cap:
                stopped = "month_cap_reached"
            if stopped:
                ctx.increment_skipped(len(asks) - n, stopped)
                break
            decision = self.client.decide(ask.state, QUESTIONS)
            if not decision.ok:
                stopped = f"jev_{decision.reason}"
                ctx.increment_failed(1, stopped)
                ctx.increment_skipped(len(asks) - n - 1, "not_asked")
                held_until = None
                if decision.status_code in ACCOUNT_REFUSALS:
                    held_until = hold(decision.reason, datetime.now(timezone.utc)).isoformat()
                ctx.log.warning("news_claims_request_failed", reason=decision.reason,
                                status_code=decision.status_code, detail=decision.detail,
                                news_item_id=ask.news_item_id, player_id=ask.player_id,
                                held_until=held_until)
                break
            release()
            charged = decision.cost_usd
            if charged is None:
                charged = UNKNOWN_COST_USD
                unpriced += 1
            cost += charged
            tokens += decision.input_tokens
            model = decision.model or model
            reading = read_answers(decision.answers)
            theirs = resolver_reading(ask.source, ask.headline, ask.body, ask.claimed_at, ask.game)
            if not store(ask, reading, decision, datetime.now(timezone.utc), cost_usd=charged,
                         resolver_reads=theirs, run_id=ctx.run_id):
                continue
            ctx.increment_records(1)
            claim = claim_of(reading)
            outcomes["claim" if claim else "no_claim" if reading.answered else "refused"] += 1
            if claim:
                claims[claim] += 1
                if theirs == claim:
                    agree += 1
                else:
                    differ += 1
                ctx.log.info(
                    "news_claim", news_item_id=ask.news_item_id, player_id=ask.player_id, player=ask.player,
                    game_date=ask.game.game_date.isoformat(), status=claim,
                    states_status=reading.states_status, chance=(reading.probabilities or {}).get(claim),
                    resolver_reads=theirs, source=ask.source,
                )

        if unpriced:
            ctx.log.warning("news_claims_cost_unknown", requests=unpriced, counted_as_usd=UNKNOWN_COST_USD)
        ctx.log.info(
            "news_claims_complete",
            asked=sum(outcomes.values()),
            unread=len(asks),
            claims=outcomes["claim"],
            no_claim=outcomes["no_claim"],
            refused=outcomes["refused"],
            by_status=dict(claims),
            resolver_agrees=agree,
            resolver_differs=differ,
            input_tokens=tokens,
            cost_usd=round(cost, 8),
            cost_unknown=unpriced,
            month_spent_usd=round(spent + cost, 6),
            month_cap_usd=cap,
            model=model,
            stopped=stopped,
        )
