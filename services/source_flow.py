"""
An outside source as a durable flow on Restate (Backboard row `restate-flows`): what one look at a source does.

    gofer's clock  ->  Source/{name}/tick   a beat: read it now
    flows          ->  here, a look         the source's pipeline runs, and everything that has changed since
                                            the last look is the answer, for the flows to pass on

    availability   every 2 minutes   the pricing engine; a late scratch's object; the teams Dime runs
    news           every 5 minutes   the news reader; the teams Dime runs
    profiles       daily             the pricing engine
    schedule       weekly            the pricing engine, and all that is timed by a tip-off

**What has changed is read from the tables, not from the run.** Live stats writes verdicts from the tip on,
so does a news claim, and so does a run somebody starts by hand; none of them tells anyone. The source's next
look finds what they wrote beside what its own run did, and is the only one that passes it on. So it looks at
the tables whatever its run did, a failed one included.

How far it has passed things on is the mark it answers with, which its object keeps and sends back with the
next look. A look whose answer is lost is asked again with the same mark, and answers the same and more. With
no mark (the first look, or Restate's storage lost) what the last ten minutes brought is passed on, and the
teams and the schedule count as changed: whoever hears a thing twice drops it.

A source polled every few minutes is read again at its next beat, whatever became of this one. The daily and
the weekly one come back sooner after a failure, for half a day.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional

from cv_core.logging import get_logger
from cv_core.nba_calendar import nba_date_et
from db.base import db, run_in_db_thread
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines import run_pipeline
from pipelines.availability import Slate, due_now
from pipelines.news_claims import reads
from pipelines.transformers.availability import REACTION_VERDICTS
from schemas.common import ApiStatus
from schemas.flows import Heard, LateScratch, Look, LookAnswer, SourceName, VerdictKey
from services import flow_timers, schedule_change

log = get_logger("source_flow")

# How far back a look without a mark reads
UNMARKED = timedelta(minutes=10)
# A look that ran behind another still polls what was due at its own beat, up to this late
BEAT_KEPT = timedelta(minutes=5)

# The daily and the weekly source after a failure, and after a run that found the pipeline's lock taken
RETRY_AFTER = timedelta(minutes=30)
LOCK_WAIT = timedelta(minutes=5)
RETRIED_FOR = timedelta(hours=12)
RETRIES = 12

# Rows nba.player_availability has had a change on since a time: whether what prices are read from moved,
# and whether a verdict became news on its own date
CHANGED_SQL = """
    SELECT player_id, game_date, game_id, verdict, previous_verdict, reason, decided_by, changed_at,
           COALESCE(moved_at > %(since)s, false), COALESCE(news_at > %(since)s, false),
           GREATEST(moved_at, news_at)
    FROM nba.player_availability
    WHERE moved_at > %(since)s OR news_at > %(since)s
    ORDER BY changed_at, player_id, game_date
"""
NEW_ITEMS_SQL = """
    SELECT i.id, i.kind, p.player_id, f.team_id
    FROM nba.news_items i
    LEFT JOIN nba.news_item_players p ON p.news_item_id = i.id
    LEFT JOIN nba.player_profiles f ON f.player_id = p.player_id
    WHERE {since}
    ORDER BY i.id, p.player_id
"""
# Who plays where, and at what position: what prices are read from of a profile
TEAMS_SQL = """
    SELECT md5(COALESCE(string_agg(concat_ws('|', f.player_id, f.team_id, p.position), ',' ORDER BY f.player_id), ''))
    FROM nba.player_profiles f JOIN nba.players p ON p.id = f.player_id
    WHERE f.team_id IS NOT NULL
"""
# The teams Dime listens on, by a player on their roster and by a news item about one (backend migration 0083)
HEAR_PLAYERS_SQL = "SELECT team_id, player_id FROM usr.dime_teams_of_players(%s::integer[])"
HEAR_NEWS_SQL = "SELECT team_id, news_item_id FROM usr.dime_teams_of_news(%s::bigint[])"


async def look(source: SourceName, req: Look) -> LookAnswer:
    """Read a source, and answer with everything that has changed since the mark."""
    return await _SOURCES[source](req, datetime.now(timezone.utc))


# ---- who is out ------------------------------------------------------------------------


async def _availability(req: Look, now: datetime) -> LookAnswer:
    beat = req.due_at if req.due_at is not None and timedelta(0) <= now - req.due_at <= BEAT_KEPT else now
    due = await run_in_db_thread(due_now, False, beat)
    did = "no list is due"
    if due.any:
        did, _ = await _run("availability", options=due.options())
    return await run_in_db_thread(_verdicts, did, req.mark, datetime.now(timezone.utc))


def _verdicts(did: str, mark: Optional[str], now: datetime) -> LookAnswer:
    """What moved since the mark: the time of the newest change passed on. Each write takes the write lock
    before it reads the time it puts on its rows, so one that is stored later has a later time. Blocking DB."""
    since = _time(mark) or now - UNMARKED
    rows = db.execute_sql(CHANGED_SQL, {"since": since}).fetchall()
    if not rows:
        return LookAnswer(did=did, timed=[])
    slate = Slate.load(nba_date_et(now))
    scratches = [
        LateScratch(player_id=player, game_date=day, verdict=verdict, previous_verdict=before, reason=reason,
                    source=decided_by, changed_at=_aware(changed_at))
        for player, day, game, verdict, before, reason, decided_by, changed_at, _, news, _ in rows
        if news and day == slate.game_date and verdict in REACTION_VERDICTS and game and not slate.tipped(game, now)
    ]
    moved = sum(row[8] for row in rows)
    return LookAnswer(did=f"{did}; {moved} verdicts moved, {len(scratches)} of them news before a tip",
                      reprice=moved > 0, timed=[], mark=max(_aware(row[10]) for row in rows).isoformat(),
                      late_scratches=scratches, heard=_heard_verdicts(scratches))


def _heard_verdicts(scratches: list[LateScratch]) -> list[Heard]:
    if not scratches:
        return []
    days = {s.player_id: s.game_date for s in scratches}
    heard: dict[int, list[VerdictKey]] = {}
    for team, player in db.execute_sql(HEAR_PLAYERS_SQL, (sorted(days),)).fetchall():
        heard.setdefault(team, []).append(VerdictKey(player_id=player, game_date=days[player]))
    return [Heard(team_id=team, verdicts=keys, news=[]) for team, keys in heard.items()]


# ---- the news feeds --------------------------------------------------------------------


async def _news(req: Look, now: datetime) -> LookAnswer:
    did, _ = await _run("news_feed")
    return await run_in_db_thread(_items, did, req.mark, now)


def _items(did: str, mark: Optional[str], now: datetime) -> LookAnswer:
    """What was stored since the mark: the newest item passed on, by its id (the feed's runs store one at a
    time, so a later item has a higher one). Blocking DB."""
    if mark is not None and mark.isdigit():
        rows = db.execute_sql(NEW_ITEMS_SQL.format(since="i.id > %s"), (int(mark),)).fetchall()
    else:
        if mark is not None:
            log.error("source_mark_unreadable", source="news", mark=mark[:200])
        rows = db.execute_sql(NEW_ITEMS_SQL.format(since="i.fetched_at >= %s"), (now - UNMARKED,)).fetchall()
    if not rows:
        return LookAnswer(did=did, timed=[])
    items: dict[int, tuple[str, dict[int, Optional[str]]]] = {}
    for item, kind, player, team in rows:
        players = items.setdefault(item, (kind, {}))[1]
        if player is not None:
            players[player] = team
    to_read = [item for item, (kind, players) in items.items()
               if reads(kind, players, {player: team for player, team in players.items() if team})]
    heard: dict[int, list[int]] = {}
    for team, item in db.execute_sql(HEAR_NEWS_SQL, (list(items),)).fetchall():
        heard.setdefault(team, []).append(item)
    return LookAnswer(did=f"{did}; {len(items)} new items, {len(to_read)} for the reader",
                      timed=flow_timers.news_to_read(now) if to_read else [], mark=str(max(items)),
                      heard=[Heard(team_id=team, verdicts=[], news=news) for team, news in heard.items()])


# ---- who plays where, and when ---------------------------------------------------------


async def _profiles(req: Look, now: datetime) -> LookAnswer:
    did, again = await _run("player_profiles")
    teams = await run_in_db_thread(_teams)
    return LookAnswer(did=did, due_at=await _again("player_profiles", again, now), reprice=teams != req.mark, timed=[],
                      mark=teams)


def _teams() -> str:
    """Which NBA team each player is on, and his position, as a digest. Blocking DB."""
    return db.execute_sql(TEAMS_SQL).fetchone()[0]


async def _schedule(req: Look, now: datetime) -> LookAnswer:
    did, again = await _run("game_start_times", options={"source": "cdn", "include_preseason": False})
    found = await run_in_db_thread(schedule_change.read, req.mark, now)
    return LookAnswer(did=f"{did}; {'the schedule has moved' if found.moved else 'the schedule stands'}",
                      due_at=await _again("game_start_times", again, now), reprice=found.moved,
                      timed=await run_in_db_thread(schedule_change.follows, now) if found.moved else [], mark=found.mark)


# ---- shared ----------------------------------------------------------------------------


async def _run(name: str, options: Optional[dict] = None) -> tuple[str, Optional[timedelta]]:
    """Run a source's pipeline. What became of it, and how soon it is worth running again (None: it is done)."""
    try:
        result = await run_pipeline(name, options=options)
    except Exception as e:
        log.error("source_pipeline_error", pipeline=name, error=str(e)[:300])
        return f"{name}: error", RETRY_AFTER
    did = f"{name}: {result.status}"
    if result.status == ApiStatus.SKIPPED:
        return did, LOCK_WAIT
    if result.status != ApiStatus.SUCCESS:
        return did, RETRY_AFTER
    # In part: the source didn't answer, and a copy we keep stood in for it
    return (f"{did}, in part", RETRY_AFTER) if result.partial else (did, None)


async def _again(name: str, after: Optional[timedelta], now: datetime) -> Optional[datetime]:
    """When the daily or the weekly source is read again before its next beat, or None when it isn't."""
    if after is None:
        return None
    runs = await run_in_db_thread(PipelineRun.count_since, name, (now - RETRIED_FOR).replace(tzinfo=None))
    if runs > RETRIES:
        log.error("source_given_up", pipeline=name, runs=runs)
        return None
    return datetime.now(timezone.utc) + after


def _time(mark: Optional[str]) -> Optional[datetime]:
    if mark is None:
        return None
    try:
        return _aware(datetime.fromisoformat(mark))
    except ValueError:
        log.error("source_mark_unreadable", source="availability", mark=mark[:200])
        return None


def _aware(at: datetime) -> datetime:
    return at if at.tzinfo is not None else at.replace(tzinfo=timezone.utc)


_SOURCES = {
    "availability": _availability,
    "news": _news,
    "profiles": _profiles,
    "schedule": _schedule,
}
