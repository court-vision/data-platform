"""
The outside sources as the flows service reads them (services/source_flow.py), against Postgres: what a look
runs, and what it answers with of all that was written since the mark it was sent. The pipelines are faked by
what they would have stored; the tests of each write what they do.

The night is Tuesday March 3, 2026: Spurs at Rockets at 7:30 PM ET, Nuggets at Lakers at 10.
"""

import asyncio
from datetime import date, datetime, time, timedelta, timezone

import pytest
from freezegun import freeze_time

from core.settings import settings
from cv_core.db.models.nba.availability import PlayerAvailability
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.news import NewsItem, NewsItemPlayer
from db.models.nba.pipeline_batch import ALL_SKIPPED, PipelineBatch
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines import news_claims
from schemas.common import ApiStatus
from schemas.flows import Look
from schemas.pipeline import PipelineResult
from services import schedule_change, source_flow

pytestmark = pytest.mark.integration

NIGHT = date(2026, 3, 3)
EARLY, LATE = "0022500801", "0022500802"
WEMBANYAMA, JOKIC, DONCIC, FREE_AGENT = 1641705, 203999, 1629029, 1630000
PLAYERS = {WEMBANYAMA: ("Victor Wembanyama", "SAS"), JOKIC: ("Nikola Jokić", "DEN"),
           DONCIC: ("Luka Dončić", "LAL"), FREE_AGENT: ("Free Agent", None)}


def et(hour: int, minute: int = 0, day: int = 3) -> datetime:
    """Eastern standard time on that day of March 2026, as UTC."""
    return datetime(2026, 3, day, tzinfo=timezone.utc) + timedelta(hours=hour + 5, minutes=minute)


def _naive(at):
    return at.astimezone(timezone.utc).replace(tzinfo=None) if at is not None else None


class Pipelines:
    """The pipelines a look runs: `stores[name]` is what a run writes, and `status` how it ends."""

    def __init__(self):
        self.ran, self.stores, self.status, self.partial = [], {}, ApiStatus.SUCCESS, False

    async def run(self, name, nba_date=None, options=None):
        self.ran.append((name, options))
        if self.status == ApiStatus.SKIPPED:
            return PipelineResult(status=self.status, message="locked", started_at="")
        run = PipelineRun.start_run(name)
        self.stores.get(name, lambda: None)()
        if isinstance(self.status, Exception):
            raise self.status
        if self.status == ApiStatus.ERROR:
            run.mark_failed("no")
        else:
            run.mark_success(1)
        return PipelineResult(status=self.status, message="", started_at="", records_processed=1, partial=self.partial)


@pytest.fixture
def source(integration_db, teams, monkeypatch):
    for pid, (name, team) in PLAYERS.items():
        Player.create(id=pid, name=name, name_normalized=name.lower(), espn_id=pid + 1)
        PlayerProfile.create(player=pid, team=team, to_year=None)
    for game_id, day, home, away, tip in (
        (EARLY, NIGHT, "HOU", "SAS", time(19, 30)), (LATE, NIGHT, "LAL", "DEN", time(22)),
        ("0022500810", NIGHT + timedelta(days=1), "DEN", "HOU", time(21)),
    ):
        Game.create(game_id=game_id, game_date=day, season="2025-26", home_team=home, away_team=away, start_time_et=tip)
    pipelines = Pipelines()
    monkeypatch.setattr(source_flow, "run_pipeline", pipelines.run)
    monkeypatch.setattr(news_claims, "idle_reason", lambda now=None: None)
    monkeypatch.setattr(settings, "availability_reads_nba_report", False)     # due until a stamp has been read
    return pipelines


def verdict(player, verdict, at, *, day=NIGHT, game=EARLY, before="available", moved=True, news=True, **more):
    """A row as the availability run leaves it."""
    key = {"player": player, "game_date": day}
    row = {"game_id": game, "verdict": verdict, "previous_verdict": before, "changed_at": _naive(at),
           "updated_at": _naive(at), "decided_by": "nba_report", "reason": "Left ankle; sprain",
           "moved_at": _naive(at) if moved else None, "news_at": _naive(at) if news else None, **more}
    PlayerAvailability.insert(**key, **row).on_conflict(
        conflict_target=[PlayerAvailability.player, PlayerAvailability.game_date], update=row).execute()


def _look(name: str, at: datetime, mark=None, due_at=None):
    with freeze_time(at):
        return asyncio.run(source_flow.look(name, Look(due_at=due_at, mark=mark)))


# ---- availability ---------------------------------------------------------------------------


def test_a_look_polls_what_is_due_at_its_beat(source):
    _look("availability", et(13))
    [(name, options)] = source.ran
    assert name == "availability" and "espn_injuries" in options["sources"]
    source.ran.clear()
    # Two minutes past the slot no list is due. A beat that waited behind a long look still polls its own
    quiet = _look("availability", et(13, 3), mark=et(13).isoformat())
    assert source.ran == [] and quiet.did == "no list is due" and quiet.mark is None and quiet.due_at is None
    _look("availability", et(13, 13), due_at=et(13, 10))
    assert [name for name, _ in source.ran] == ["availability"]
    source.ran.clear()
    _look("availability", et(13, 27), due_at=et(13, 10))         # but not one from long ago
    assert source.ran == []


def test_a_verdict_goes_to_the_engine_the_late_scratch_and_the_teams_that_listen(source, teams):
    teams.dime(5, WEMBANYAMA, JOKIC)
    teams.dime(6, WEMBANYAMA)
    teams.dime(7, WEMBANYAMA, paused=True)
    teams.dime(8, WEMBANYAMA, listens=False)
    source.stores["availability"] = lambda: verdict(WEMBANYAMA, "out", et(18, 0, day=3))
    answer = _look("availability", et(18), mark=et(17, 58).isoformat())

    assert answer.reprice and answer.timed == [] and answer.due_at is None
    [scratch] = answer.late_scratches
    assert (scratch.player_id, scratch.game_date, scratch.verdict, scratch.previous_verdict) == (
        WEMBANYAMA, NIGHT, "out", "available")
    assert (scratch.reason, scratch.source, scratch.changed_at) == ("Left ankle; sprain", "nba_report", et(18))
    assert [(h.team_id, [(v.player_id, v.game_date) for v in h.verdicts], h.news) for h in answer.heard] == [
        (5, [(WEMBANYAMA, NIGHT)], []), (6, [(WEMBANYAMA, NIGHT)], [])]
    assert datetime.fromisoformat(answer.mark) == et(18)
    # The next look has nothing to pass on, and the mark stands
    source.stores.clear()
    after = _look("availability", et(18, 2), mark=answer.mark)
    assert (after.reprice, after.late_scratches, after.heard, after.mark) == (False, [], [], None)


def test_what_live_stats_or_a_claim_wrote_is_passed_on_by_the_next_look(source):
    verdict(JOKIC, "out", et(13, 2), game=LATE, decided_by="news_claim")
    answer = _look("availability", et(13, 3), mark=et(13).isoformat())      # no list is due then
    assert source.ran == [] and answer.reprice
    assert [(s.player_id, s.source) for s in answer.late_scratches] == [(JOKIC, "news_claim")]


def test_a_failed_poll_still_passes_on_what_is_stored(source):
    verdict(WEMBANYAMA, "doubtful", et(17, 59))
    for status in (ApiStatus.ERROR, ApiStatus.SKIPPED, RuntimeError("no")):
        source.status = status
        answer = _look("availability", et(18), mark=et(17, 58).isoformat())
        assert len(answer.late_scratches) == 1 and answer.due_at is None     # the next beat is the retry
        assert datetime.fromisoformat(answer.mark) == et(17, 59)


def test_only_news_of_tonight_before_its_tip_is_a_late_scratch(source):
    verdict(WEMBANYAMA, "out", et(19, 31))                                    # his game has tipped
    verdict(JOKIC, "probable", et(19, 31), game=LATE)                         # nothing to swap for
    verdict(JOKIC, "out", et(19, 31), day=NIGHT + timedelta(days=1), game="0022500810", news=False)
    verdict(DONCIC, "available", et(19, 31), game=None)                       # no game
    answer = _look("availability", et(19, 32), mark=et(19, 30).isoformat())
    assert answer.reprice and answer.late_scratches == [] and answer.heard == []


def test_a_return_that_moved_reprices_and_is_no_news(source):
    verdict(WEMBANYAMA, "out", et(18, 1), news=False)
    answer = _look("availability", et(18, 2), mark=et(18).isoformat())
    assert answer.reprice and answer.late_scratches == []


def test_news_without_a_move_reaches_the_teams_and_not_the_engine(source, teams):
    """The league's report wrote him out the evening before; the first look on the day is when it is news."""
    teams.dime(5, WEMBANYAMA)
    verdict(WEMBANYAMA, "out", et(8), changed_at=_naive(et(17, day=2)), moved_at=_naive(et(17, day=2)))
    answer = _look("availability", et(8), mark=et(7, 58).isoformat())
    assert not answer.reprice and [s.changed_at for s in answer.late_scratches] == [et(17, day=2)]
    assert [h.team_id for h in answer.heard] == [5]


def test_without_a_mark_the_last_ten_minutes_are_passed_on(source):
    verdict(WEMBANYAMA, "out", et(17, 45))
    verdict(JOKIC, "out", et(17, 55), game=LATE)
    for mark in (None, "yesterday"):
        assert [s.player_id for s in _look("availability", et(18), mark=mark).late_scratches] == [JOKIC]


# ---- news -----------------------------------------------------------------------------------


def _item(n: int, player=None, kind="injury", at=None):
    at = _naive(at or datetime.now(timezone.utc))
    item = NewsItem.create(source="rotowire_rss", source_item_id=str(n), headline=f"item {n}", kind=kind,
                           fetched_at=at, published_at=at)
    if player is not None:
        NewsItemPlayer.create(news_item=item.id, player=player, linked_by="name")
    return item.id


def test_new_items_start_the_reader_and_reach_the_teams(source, teams):
    teams.dime(5, WEMBANYAMA)
    old = _item(1, WEMBANYAMA)
    stored = []
    source.stores["news_feed"] = lambda: stored.extend(
        [_item(2, WEMBANYAMA), _item(3, JOKIC), _item(4, WEMBANYAMA, kind="rumor")])
    answer = asyncio.run(source_flow.look("news", Look(mark=str(old))))        # the function reads the real clock
    assert [name for name, _ in source.ran] == ["news_feed"]
    assert answer.mark == str(stored[-1]) and not answer.reprice and answer.due_at is None
    assert [(t.object, t.key) for t in answer.timed] == [("NewsReader", "nba")]
    assert [(h.team_id, h.verdicts, h.news) for h in answer.heard] == [(5, [], [stored[0]])]

    source.stores.clear()
    after = asyncio.run(source_flow.look("news", Look(mark=answer.mark)))
    assert (after.mark, after.timed, after.heard) == (None, [], [])


def test_items_the_reader_passes_over_dont_start_it(source, monkeypatch):
    first = _item(1)
    _item(2, WEMBANYAMA, kind="rumor")
    _item(3, FREE_AGENT)
    last = _item(4)
    answer = _look("news", et(12), mark=str(first))
    assert answer.timed == [] and answer.mark == str(last)
    _item(5, WEMBANYAMA)
    monkeypatch.setattr(news_claims, "idle_reason", lambda now=None: "switched_off")
    assert _look("news", et(12), mark=answer.mark).timed == []


def test_without_a_mark_the_news_of_the_last_ten_minutes_is_passed_on(source):
    _item(1, WEMBANYAMA, at=et(11, 49))
    late = _item(2, JOKIC, at=et(11, 55))
    source.status = ApiStatus.ERROR
    for mark in (None, "not an id"):
        answer = _look("news", et(12), mark=mark)
        assert answer.did == "news_feed: error; 1 new items, 1 for the reader" and answer.mark == str(late)
    assert _look("news", et(13)).mark is None                    # nothing in the last ten: no mark to keep yet


# ---- profiles and the schedule --------------------------------------------------------------


def test_the_engine_hears_when_a_player_changes_team_and_not_of_a_day_like_the_last(source):
    first = _look("profiles", et(6))
    assert first.reprice and first.mark and first.due_at is None and first.did == "player_profiles: success"
    same = _look("profiles", et(6, day=4), mark=first.mark)
    assert not same.reprice and same.mark == first.mark
    source.stores["player_profiles"] = lambda: PlayerProfile.update(team="LAL").where(
        PlayerProfile.player == FREE_AGENT).execute()
    signed = _look("profiles", et(6, day=5), mark=same.mark)
    assert signed.reprice and signed.mark != same.mark and signed.timed == []


def test_the_engine_hears_when_a_position_changes(source):
    first = _look("profiles", et(6))
    source.stores["player_profiles"] = lambda: Player.update(position="F-C").where(Player.id == WEMBANYAMA).execute()
    moved = _look("profiles", et(6, day=4), mark=first.mark)
    assert moved.reprice and moved.mark != first.mark
    assert not _look("profiles", et(6, day=5), mark=moved.mark).reprice


def test_the_daily_source_comes_back_after_a_failure_for_half_a_day(source):
    at, source.status = et(6), ApiStatus.ERROR
    tries = 0
    while at is not None:
        tries += 1
        answer = _look("profiles", at)
        assert answer.due_at is None or answer.due_at == at + timedelta(minutes=30)
        at = answer.due_at
    assert tries == 13
    source.status = ApiStatus.SKIPPED                            # somebody's own run has the lock
    assert _look("profiles", et(6, day=5)).due_at == et(6, 5, day=5)


def test_a_moved_game_is_followed_by_everything_timed_by_a_tip(source, teams):
    teams.dime(5)
    teams.dime(6, paused=True)
    teams.add(9, account={"daily_actions_level": "act"})
    stands = _look("schedule", et(12))
    assert source.ran == [("game_start_times", {"source": "cdn", "include_preseason": False})]
    assert stands.reprice and stands.mark                         # the first look of all: counted as moved
    same = _look("schedule", et(12), mark=stands.mark)
    assert (same.reprice, same.timed, same.mark) == (False, [], stands.mark)

    source.stores["game_start_times"] = lambda: Game.update(start_time_et=time(18)).where(Game.game_id == EARLY).execute()
    moved = _look("schedule", et(12), mark=same.mark)
    assert moved.reprice and moved.mark != same.mark
    assert {(t.object, t.key): t.due_at for t in moved.timed} == {
        ("Calendar", "day-turn"): et(3, 5, day=4),
        ("Night", "2026-03-03"): et(23, 0) + timedelta(hours=2, minutes=30),
        ("Calendar", "pre-game"): et(15, 30),                     # 150 minutes before the first tip, now 6 PM
        ("Team", "5"): et(12),
    }


def test_a_night_whose_fallback_has_gone_by_is_looked_at_now_unless_its_looks_have_begun(source):
    """The last tip is found to have been hours earlier than the schedule had it."""
    mark = _look("schedule", et(22)).mark
    source.stores["game_start_times"] = lambda: Game.update(start_time_et=time(17)).where(Game.game_date == NIGHT).execute()
    moved = _look("schedule", et(22), mark=mark)
    assert [t.due_at for t in moved.timed if t.object == "Night"] == [et(22)]
    PipelineBatch.open("post_game", NIGHT, ALL_SKIPPED, "waiting")
    assert "Night" not in {t.object for t in _look("schedule", et(22), mark=mark).timed}


def test_a_game_moved_beside_a_look_is_in_the_comparison_or_left_for_the_next(source):
    """The mark a look answers with never holds a change the look didn't pass on."""
    before = schedule_change.read(None, et(12))
    Game.update(start_time_et=time(20)).where(Game.game_id == LATE).execute()
    read = schedule_change.read(before.mark, et(12))
    assert read.moved and read.mark != before.mark
    assert schedule_change.read(read.mark, et(12)) == schedule_change.Reading(False, read.mark)
    # Another day's mark: compared from its own day on, and answered with today's
    tomorrow = schedule_change.read(read.mark, et(12, day=4))
    assert not tomorrow.moved and tomorrow.mark.startswith("2026-03-04 ")


def test_a_night_going_by_is_no_change_to_the_schedule(source):
    mark = _look("schedule", et(12)).mark
    later = _look("schedule", et(12, day=4), mark=mark)
    assert not later.reprice and later.mark.startswith("2026-03-04 ") and later.mark != mark
    # A game of the days between that was taken off is one, though it is behind us
    Game.delete().where(Game.game_id == LATE).execute()
    assert _look("schedule", et(12, day=4), mark=mark).reprice


def test_a_schedule_read_from_our_own_copy_is_read_again(source):
    source.partial = True
    answer = _look("schedule", et(12))
    assert answer.did.startswith("game_start_times: success, in part") and answer.due_at == et(12, 30)
