"""
News claims pipeline: what each stored news item says about a player's next
game, as a decision model reads it, and the claims that moves a verdict.

James (2026-12-05): news often comes before the NBA's official report, so a
verdict should be able to move on news first; try a structured decision model
such as Jev for reading it. The news feed (pipelines/news_feed.py) already
stores the items. This asks Jev (TypeSafe's "System One" model, through
OpenRouter: cv_core.jev) two questions about each one and each
player it is about: does the text say whether he plays his team's next game,
and which of the NBA report's five words does it give him for it
(pipelines/transformers/news_claims.py has the questions and how an answer is
read). Every answer is a row of nba.news_claims.

**Live since 2026-12-11 (James's pick, after four days in shadow).** An answer
that clears both floors (`claim_of`) about a game still ahead is a claim, and
is written to the report log (nba.availability_reports) as a `news_claim`
under that game's date, timed by when the item was written. The resolver
weighs it by that time against the NBA's report and ESPN's dated notes: news
moves the verdict first, and the report takes over when it speaks
(pipelines/transformers/availability.py; pipelines/availability.py for what
the report does about a claim it never repeats). A verdict a claim moves for a
game of today's that has not tipped is a late scratch like any other, and is
recorded as one (`verdict.reaction`) in the transaction that writes the claim,
so the two are kept or lost together. `NEWS_CLAIMS_LIVE=false` puts the reader
back in shadow: it keeps asking and storing, writes no claim to the log, and
the availability job takes the claims already there out of the verdicts on its
next tick.

Every answer stays in nba.news_claims whatever it led to: that table is what
the claims are graded from, against who played and against the resolver's own
reading of the same text (`blurb_status`), on the dashboard's Availability
page.

**It spends money**, a little: each request is billed for its input, about 400
tokens at $0.042 a million when this was written, so a few hundredths of a
cent per hundred items. Three things bound it: no OpenRouter key, no call
(`OPENROUTER_API_KEY`; `NEWS_CLAIMS_ENABLED=false` stops it with the key in
place); at most `news_claims_max_per_run` requests a run; and nothing is asked
once the calendar month's requests have cost `news_claims_monthly_cap_usd`
(summed from the rows, which keep what each request cost). An answer that
comes without its cost is counted as `UNKNOWN_COST_USD`, several times a usual
request, so a change in the API's shape cannot quietly switch the cap off.

It has no clock: the news feed records a news.to_read event with the items it
stores that this reads (`reads`; backend migration 0075), and gofer's
news-claims job calls the route on it, which still starts no run when nothing
is unread (`idle_reason`). An item is read within the tick that stored it, and
a run that failed is sent its events again.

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
5. The claims, once the asking is done: every stored answer that is a claim
   about a game still ahead and is not in the report log yet (`unwritten`),
   written there a date at a time (`record_claims`). Read from the table, not
   from this run's answers, so a run that died after step 4 loses nothing: the
   next one writes what it left, and the trigger starts one for that alone.

Counters: records = rows written to nba.news_claims. Skipped = a pair not asked
this run (the run ended on a failed request, ran out of time, or the month's
cap was reached). Failed = the request that could not be made, or a date whose
claims could not be written to the log (a late scratch among them that could
not be recorded is one way: nothing of that date is written then).
"""

from __future__ import annotations

import time as clock
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Mapping, Optional

from cv_core.jev import Decision, JevClient
from cv_core.nba_calendar import nba_date_et
from core.settings import settings
from db.base import db
from cv_core.db.models.nba import Game, NewsClaim, Player
from pipelines.availability import NEXT_GAME_REACH, Observation, record_claims
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.transformers.availability import ET, Report
from pipelines.transformers.news_claims import (
    CLAIM_KINDS,
    QUESTIONS,
    Reading,
    TeamGame,
    claim_confidence,
    claim_of,
    next_game,
    read_answers,
    resolver_reading,
    state_for,
    still_ahead,
)

NAME = "news_claims"

# An item naming more players than this is a roundup, not a note about one of them.
MAX_PLAYERS = 4
# The event that starts the reader (backend migration 0075): the news feed records it for the
# items `reads` says the reader reads, with the items, in the same transaction.
NEWS_TO_READ = "news.to_read"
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
# The stored answers about games from a date on that the report log has no row for,
# oldest first. Which of them are claims, and still ahead, is decided in `unwritten`.
UNWRITTEN_SQL = """
    SELECT c.news_item_id, c.player_id, c.game_date, c.game_id, c.claimed_at, c.states_status, c.status,
           c.confidence, c.probabilities, i.headline, p.team_id, g.start_time_et, g.home_team_id, g.away_team_id
    FROM nba.news_claims c
    JOIN nba.news_items i ON i.id = c.news_item_id
    LEFT JOIN nba.player_profiles p ON p.player_id = c.player_id
    LEFT JOIN nba.games g ON g.game_id = c.game_id AND g.game_date = c.game_date
    LEFT JOIN nba.availability_reports r
           ON r.game_date = c.game_date AND r.player_id = c.player_id AND r.source = 'news_claim'
          AND r.news_item_id = c.news_item_id
    WHERE c.game_date >= %s AND c.status IS NOT NULL AND r.id IS NULL
    ORDER BY c.claimed_at, c.id
"""
# The item's words kept on a claim's row in the log, as the source's wording
DETAIL_CHARS = 240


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


def held_until(now: datetime) -> Optional[datetime]:
    """When the reader asks again after a refusal, or None when it is not holding off."""
    return _hold.until if held(now) is not None else None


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


def unwritten(now: datetime) -> dict[date, list[Observation]]:
    """The stored claims the report log does not have yet, by the date of the game each
    is about: answers that clear both floors, about a game still ahead at `now` (one
    that has tipped is past moving) that is still his team's that date (a game moved
    since, or a player traded since, is not what the item spoke of).
    Each as the `news_claim` report it becomes: the status, timed by when the item was
    written, with the item's headline as its wording. Blocking DB."""
    today = now.astimezone(ET).date()
    waiting: dict[date, list[Observation]] = {}
    for (item_id, player_id, game_date, game_id, claimed_at, states_status, status, confidence, probabilities,
         headline, team, start_time, home, away) in db.execute_sql(UNWRITTEN_SQL, (today,)).fetchall():
        reading = Reading(states_status=states_status, status=status, confidence=confidence,
                          probabilities=dict(probabilities) if isinstance(probabilities, dict) else None)
        claim = claim_of(reading)
        if claim is None or team is None or team not in (home, away):
            continue
        tip = datetime.combine(game_date, start_time, tzinfo=ET) if start_time else None
        if not still_ahead(TeamGame(game_id, game_date, away if team == home else home, team == home, tip), now):
            continue
        waiting.setdefault(game_date, []).append(Observation(
            player_id,
            Report(
                source="news_claim", status=claim, observed_at=now, source_time=_aware(claimed_at),
                game_id=game_id, detail=_clip(headline), confidence=claim_confidence(reading),
            ),
            team=team, news_item_id=item_id,
        ))
    return waiting


def _clip(text: Optional[str]) -> Optional[str]:
    text = " ".join((text or "").split())
    if not text:
        return None
    return text if len(text) <= DETAIL_CHARS else text[: DETAIL_CHARS - 1].rstrip() + "…"


def reads(kind: str, player_ids: Iterable[int], team_of: Mapping[int, str]) -> bool:
    """Whether a stored item is one the reader reads (UNREAD_SQL's rule, at the time it is stored):
    a kind that can say whether a player plays, about one to MAX_PLAYERS players, one of them on a
    team (a player with no team has no game to be asked about). The news feed records news.to_read
    for these items only, so the reader is never started for an item it would pass over."""
    players = set(player_ids)
    return kind in CLAIM_KINDS and 0 < len(players) <= MAX_PLAYERS and any(p in team_of for p in players)


def idle_reason(now: Optional[datetime] = None) -> Optional[str]:
    """Why a run now would have nothing to do, or None when there is something to ask
    or a claim to write: what the news trigger checks before it starts one. Blocking DB."""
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
    if settings.news_claims_live and unwritten(now):
        return None         # a claim to write costs nothing, so the month's cap does not hold it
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
    """One run: ask Jev about every unread (item, player), store each answer, and
    write the claims among them to the report log."""

    config = PipelineConfig(
        name=NAME,
        display_name="News Claims",
        description="Asks a decision model (Jev) what each stored news item says about a player's next game; "
                    "a claim it is sure of moves his verdict until the NBA's report speaks",
        target_table="nba.news_claims",
        category=PipelineCategory.SCHEDULED,
        trigger_slug="news-claims",
        cron_job="news-claims",         # gofer's news-claims job, on news.to_read
        # Its route skips while nothing is unread; the dashboard's Run runs anyway.
        force_on_run=True,
        timeout_seconds=180,
    )

    def __init__(self):
        super().__init__()
        key = settings.openrouter_api_key
        self.client = JevClient(key.get_secret_value() if key is not None else None, settings.news_claims_model)

    def execute(self, ctx: PipelineContext) -> None:
        now = datetime.now(timezone.utc)
        if not settings.news_claims_enabled or not self.client.enabled:
            ctx.log.info("news_claims_off", reason="switched_off" if self.client.enabled else "no_key")
            return
        if not table_ready():
            # A run forced before the backend's migration: idle, not a failure
            ctx.log.warning("news_claims_off", reason="table_missing")
            return
        self._ask(ctx, now)
        if settings.news_claims_live:
            self._write_claims(ctx)

    def _ask(self, ctx: PipelineContext, now: datetime) -> None:
        """Steps 1 to 4: the unread, asked one after another, each answer stored."""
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

    @staticmethod
    def _write_claims(ctx: PipelineContext) -> None:
        """Step 5: the stored claims the report log does not have, written a date at a time,
        each date's late scratches recorded with it (`record_claims`). Never raises: the
        answers are stored, so a date that could not be written is counted and logged, and
        the next run writes it."""
        now = datetime.now(timezone.utc)
        try:
            waiting = unwritten(now)
        except Exception as exc:
            ctx.increment_failed(1, "claims_not_read")
            ctx.log.error("news_claims_not_written", error=f"{type(exc).__name__}: {exc}")
            return
        if not waiting:
            return
        written = changed = reactions = 0
        for game_date, claims in sorted(waiting.items()):
            try:
                result, held = record_claims(game_date, claims, now=now, run_id=ctx.run_id)
            except Exception as exc:
                ctx.increment_failed(len(claims), "claims_not_written")
                ctx.log.error("news_claims_not_written", game_date=game_date.isoformat(), claims=len(claims),
                              error=f"{type(exc).__name__}: {exc}")
                continue
            written += result.reports
            changed += len(result.changes)
            for change in result.changes:
                ctx.log.info(
                    "news_claim_verdict", player_id=change.player_id, game_date=game_date.isoformat(),
                    verdict=change.verdict, previous_verdict=change.previous_verdict,
                    decided_by=change.decided_by, game_id=change.game_id,
                )
            reactions += len(held)
        ctx.log.info(
            "news_claims_written",
            run_date=nba_date_et(now).isoformat(),
            dates=[day.isoformat() for day in sorted(waiting)],
            claims=sum(len(claims) for claims in waiting.values()),
            reports_written=written,
            verdicts_changed=changed,
            reactions=reactions,
        )
