"""
The news feed against Postgres (pipelines/news_feed.py): what a tick stores in
nba.news_items and its link tables, what a second tick leaves alone, the cross-source
dedup, the watch set and the `raw` prune, and the news reader's event (news.to_read) the
tick records with the items. (Dime's dime.news is the backend's trigger on the player links,
migration 0075, tested there.)

The sources are the fixtures in tests/fixtures/news/ (fetched 2026-11-05) and two injury
notes; the HTTP calls are faked, everything under them runs for real under freeze_time.
07:00Z is a tick RealGM is read on (one in three); 07:05Z is not.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from freezegun import freeze_time

from core.settings import settings
from cv_core.db.models.lineup_snapshots import LineupSnapshot, LineupSnapshotPlayer
from cv_core.db.models.nba.news import NewsItem, NewsItemPlayer, NewsItemTeam
from cv_core.db.models.nba.player_ownership import PlayerOwnership
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from pipelines.extractors.espn_injuries import EspnInjury
from pipelines.extractors.news_feeds import parse_espn_player_news, parse_realgm_rss, parse_rotowire_rss
from pipelines.news_feed import NewsFeedPipeline, prune_raw, watch_set
from pipelines.transformers import normalize_name
from schemas.common import ApiStatus

pytestmark = pytest.mark.integration

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "news"
ROTOWIRE = (FIXTURES / "rotowire_2026-11-05.xml").read_bytes()
REALGM = (FIXTURES / "realgm_2026-11-05.xml").read_bytes()
BALL_NEWS = json.loads((FIXTURES / "espn_player_news_4432816.json").read_text())

BALL, KREJCI, KNUEPPEL, GILBERT, YOUNG = 1630163, 1630249, 1642851, 1642354, 1629027
PLAYERS = {
    BALL: ("LaMelo Ball", 4432816, "CHA"),
    KREJCI: ("Vít Krejčí", 4592402, "ATL"),          # as nba.players has him; the feeds write "Vit Krejci"
    KNUEPPEL: ("Kon Knueppel", 5104157, "CHA"),
    GILBERT: ("Keshon Gilbert", 4585618, "ATL"),
    YOUNG: ("Trae Young", 4277905, "WAS"),
}
RG_TICK, PLAIN_TICK = "2026-11-05T07:00:00", "2026-11-05T07:05:00"


def _utc(at: str) -> datetime:
    return datetime.fromisoformat(at).replace(tzinfo=timezone.utc)


def note(pid: int, detail: str, written: str, item_id: str = None) -> EspnInjury:
    name, espn_id, team = PLAYERS[pid]
    return EspnInjury(
        item_id=item_id or f"note-{pid}", espn_id=espn_id, name=name, team=team, status="out",
        espn_status="Out", fantasy_status="OUT", reason="Knee", detail=detail, long_comment=None,
        expected_return=None, source_time=_utc(written),
    )


class FakeFetcher:
    def __init__(self):
        self.player_reads: list[int] = []
        self.down: set[str] = set()

    def _check(self, source):
        if source in self.down:
            raise ConnectionError(f"{source} is down")

    def espn_player_news(self, espn_id, limit=5):
        self._check("espn_player_news")
        self.player_reads.append(espn_id)
        return parse_espn_player_news(BALL_NEWS, espn_id) if espn_id == 4432816 else []

    def rotowire(self):
        self._check("rotowire_rss")
        return parse_rotowire_rss(ROTOWIRE)

    def realgm(self):
        self._check("realgm_rss")
        return parse_realgm_rss(REALGM)


@pytest.fixture
def feeds(integration_db, emit_event, monkeypatch):
    for pid, (name, espn_id, team) in PLAYERS.items():
        # name_normalized as the writers of nba.players store it: lowercased, accents kept.
        Player.create(id=pid, name=name, name_normalized=name.lower().strip(), espn_id=espn_id)
        PlayerProfile.create(player=pid, team=team, to_year=None)
    # Ball is on a tracked roster; Young is the one most-rostered other.
    snap = LineupSnapshot.create(provider="espn", provider_league_id="552315826", season=2027, provider_team_id=1,
                                 team_name="Test", scoring_period_id=15, nba_date=date(2026, 11, 4), player_count=1)
    LineupSnapshotPlayer.create(snapshot=snap, player_id=4432816, player_name="LaMelo Ball", lineup_slot_id=0)
    for pid, pct in ((YOUNG, 99.1), (BALL, 99.5), (KREJCI, 2.0)):
        PlayerOwnership.create(player=pid, snapshot_date=date(2026, 11, 4), rost_pct=pct)
    monkeypatch.setattr(settings, "news_free_agents", 1)
    monkeypatch.setattr(settings, "news_watch_slices", 1)
    return Feeds()


class Feeds:
    def __init__(self):
        self.injuries: list[EspnInjury] = []
        self.fetcher = FakeFetcher()

    def tick(self, at: str):
        pipeline = NewsFeedPipeline()
        pipeline.injuries_extractor.extract = lambda: (list(self.injuries), 0)
        pipeline.fetcher = self.fetcher
        seen = []
        pipeline.after_execute = seen.append
        with freeze_time(at):
            result = pipeline._run_sync()
        assert result.status == ApiStatus.SUCCESS, result.error
        return result, dict(seen[0].skip_reasons), dict(seen[0].failure_reasons)


def items() -> dict[tuple[str, str], NewsItem]:
    return {(i.source, i.source_item_id): i for i in NewsItem.select()}


def links(item: NewsItem) -> tuple[list[tuple[int, str]], list[str]]:
    players = sorted((l.player_id, l.linked_by) for l in NewsItemPlayer.select().where(NewsItemPlayer.news_item == item))
    teams = sorted(t.team_id for t in NewsItemTeam.select().where(NewsItemTeam.news_item == item))
    return players, teams


def test_a_tick_stores_each_sources_items_linked_to_their_players(feeds):
    feeds.injuries = [note(GILBERT, "Gilbert (knee) has been ruled out for Thursday's game against the Hornets.",
                           "2026-11-05T06:30:00")]

    result, skips, failures = feeds.tick(RG_TICK)

    stored = items()
    assert failures == {}
    assert sorted(feeds.fetcher.player_reads) == [4277905, 4432816]
    gilbert = stored[("espn_injuries", "note-1642354:20261105T0630")]
    assert (gilbert.kind, links(gilbert)) == ("availability", ([(GILBERT, "espn_id")], ["ATL"]))
    ball = stored[("espn_player_news", "53762846")]
    assert ball.kind == "performance" and links(ball) == ([(BALL, "espn_id")], ["CHA"])
    krejci = stored[("rotowire_rss", "nba537626")]
    assert (krejci.kind, krejci.attribution) == ("injury", "Rotowire")
    assert links(krejci) == ([(KREJCI, "name")], ["ATL"])
    knueppel = next(i for i in stored.values() if i.headline == "Kon Knueppel Leaves Game With Leg Soreness")
    assert (knueppel.source, knueppel.kind, links(knueppel)) == ("realgm_rss", "injury", ([(KNUEPPEL, "name")], ["CHA"]))

    # Ball's Rotowire RSS item is ESPN's item in other words' clothing: the ESPN one is kept.
    assert ("rotowire_rss", "nba537628") not in stored
    assert skips["duplicate"] == 1
    # Booker, Wembanyama and George are no one here; RealGM's league stories name no one either.
    assert skips["name_unmatched"] == 3
    assert skips["unlinked"] >= 3 + 4
    assert result.records_processed == len(stored)



def _to_read(since: int) -> list[list[int]]:
    from db.base import db
    rows = db.execute_sql("SELECT keys FROM ops.events WHERE id > %s AND kind = 'news.to_read' ORDER BY id",
                          (since,)).fetchall()
    return [(k if isinstance(k, dict) else json.loads(k))["items"] for (k,) in rows]


def test_a_tick_records_the_readers_event_with_the_items_it_reads(feeds):
    """news.to_read names the items the news reader reads (an injury, availability or lineup item about
    a player on a team), once a tick: Ball's box score recap is not one, so it starts nothing."""
    from db.base import db
    (last,), = db.execute_sql("SELECT COALESCE(max(id), 0) FROM ops.events").fetchall()
    feeds.injuries = [note(GILBERT, "Gilbert (knee) has been ruled out for Thursday's game against the Hornets.",
                           "2026-11-05T06:30:00")]
    try:
        feeds.tick(RG_TICK)
        stored = items()
        read = sorted(i.id for i in stored.values() if i.kind in ("injury", "availability", "lineup"))
        assert read and _to_read(last) == [read]
        assert stored[("espn_player_news", "53762846")].id not in read
        # A tick that stores nothing records nothing
        feeds.tick(PLAIN_TICK)
        assert len(_to_read(last)) == 1
    finally:
        db.execute_sql("DELETE FROM ops.events WHERE id > %s AND kind = 'news.to_read'", (last,))


def test_a_second_tick_stores_nothing(feeds):
    feeds.tick(RG_TICK)
    before = len(items())

    result, skips, _ = feeds.tick("2026-11-05T07:15:00")

    assert len(items()) == before and result.records_processed == 0
    assert skips["seen"] >= before


def test_a_note_espn_rewrites_is_a_new_item(feeds):
    feeds.injuries = [note(GILBERT, "Gilbert (knee) is questionable for Thursday.", "2026-11-05T06:30:00")]
    feeds.tick(PLAIN_TICK)
    feeds.injuries = [note(GILBERT, "Gilbert (knee) has been ruled out for Thursday.", "2026-11-05T07:20:00")]

    feeds.tick("2026-11-05T07:25:00")

    notes = sorted(i.headline for i in NewsItem.select().where(NewsItem.source == "espn_injuries"))
    assert notes == ["Gilbert (knee) has been ruled out for Thursday.", "Gilbert (knee) is questionable for Thursday."]


def test_realgm_waits_for_its_tick_and_a_source_that_is_down_is_counted(feeds):
    feeds.fetcher.down = {"rotowire_rss"}

    _, _, failures = feeds.tick(PLAIN_TICK)

    assert failures == {"rotowire_rss_unavailable": 1}
    assert {s for s, _ in items()} == {"espn_player_news"}


def test_past_the_read_budget_the_other_players_wait_and_the_rest_of_the_tick_runs(feeds, monkeypatch):
    monkeypatch.setattr(settings, "news_player_read_budget_seconds", 0)

    _, skips, failures = feeds.tick(PLAIN_TICK)

    assert feeds.fetcher.player_reads == [] and skips["player_reads_over_budget"] == 2
    assert not failures and ("rotowire_rss", "nba537626") in items()


def test_the_watch_set_reads_tracked_rosters_then_the_most_rostered_others(feeds):
    assert watch_set(free_agents=1, cap=10) == [4432816, 4277905]
    assert watch_set(free_agents=2, cap=10) == [4432816, 4277905, 4592402]
    assert watch_set(free_agents=1, cap=1) == [4277905]


def test_raw_is_cleared_after_thirty_days(feeds):
    feeds.tick(PLAIN_TICK)
    old = NewsItem.select().first()
    NewsItem.update(fetched_at=_utc(PLAIN_TICK) - timedelta(days=31)).where(NewsItem.id == old.id).execute()

    assert prune_raw(_utc(PLAIN_TICK)) == 1
    assert NewsItem.get_by_id(old.id).raw is None
    assert NewsItem.select().where(NewsItem.raw.is_null(False)).count() == len(items()) - 1
