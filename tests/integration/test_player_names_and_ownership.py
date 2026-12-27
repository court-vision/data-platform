"""Players whose names the sources write in more than one way, against Postgres. The NBA writes "Nikola Jokić"
and "Bobby Portis Jr.", ESPN "Nikola Jokic" and "Bobby Portis". Every job that writes nba.players stores the name
to look up without its accents, and the ownership job finds a player by his ESPN id where the names differ by more than that."""

from __future__ import annotations

from datetime import date

import pytest

from cv_core.db.models.nba import PlayerOwnership
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from pipelines.context import PipelineContext
from pipelines.live_game_stats import ensure_players
from pipelines.player_ownership import PlayerOwnershipPipeline
from pipelines.player_profiles import PlayerProfilesPipeline

pytestmark = pytest.mark.integration

JOKIC, WEMBANYAMA, PORTIS = 203999, 1641705, 1626171


def _index_row(pid: int, first: str, last: str) -> dict:
    return {"PERSON_ID": pid, "PLAYER_FIRST_NAME": first, "PLAYER_LAST_NAME": last, "POSITION": "C"}


def test_the_daily_profiles_store_a_name_without_its_accents():
    Player.create(id=JOKIC, name="Nikola Jokić", name_normalized="nikola jokić")   # as it was written before
    pipeline = PlayerProfilesPipeline()
    pipeline.nba_extractor.get_player_index = lambda: [_index_row(JOKIC, "Nikola", "Jokić"),
                                                       _index_row(WEMBANYAMA, "Victor", "Wembanyama")]
    pipeline.execute(PipelineContext("player_profiles"))

    assert [(p.name, p.name_normalized) for p in Player.select().order_by(Player.id)] == [
        ("Nikola Jokić", "nikola jokic"), ("Victor Wembanyama", "victor wembanyama")]


def test_a_live_box_score_stores_a_name_without_its_accents():
    assert ensure_players({JOKIC: "Nikola Jokić"}) == 1
    assert Player.get_by_id(JOKIC).name_normalized == "nikola jokic"


def test_ownership_finds_a_player_by_his_name_and_else_by_his_espn_id():
    ensure_players({JOKIC: "Nikola Jokić", PORTIS: "Bobby Portis Jr.", WEMBANYAMA: "Victor Wembanyama"})
    Player.update(espn_id=3064482).where(Player.id == PORTIS).execute()
    for pid in (JOKIC, PORTIS, WEMBANYAMA):
        PlayerProfile.create(player=pid)
    pipeline = PlayerOwnershipPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {
        "nikola jokic": {"espn_id": 3112335, "rost_pct": 99.9},
        "bobby portis": {"espn_id": 3064482, "rost_pct": 61.2},
        "victor wembanyama": {"espn_id": 5104157, "rost_pct": None},      # ESPN gave none
        "nobody we know": {"espn_id": 1, "rost_pct": 3.0},
    }
    pipeline.execute(PipelineContext("player_ownership", nba_date=date(2026, 12, 25)))

    assert {row.player_id: float(row.rost_pct) for row in PlayerOwnership.select()} == {JOKIC: 99.9, PORTIS: 61.2}


def test_ownership_goes_to_the_player_named_and_not_to_a_row_that_holds_his_espn_id():
    """2026-11-17: another row held Tacko Fall's ESPN id, so his own row had none."""
    ensure_players({1629605: "Tacko Fall", 99: "Stale Row"})
    Player.update(espn_id=3904625).where(Player.id == 99).execute()
    for pid in (1629605, 99):
        PlayerProfile.create(player=pid)
    pipeline = PlayerOwnershipPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {"tacko fall": {"espn_id": 3904625, "rost_pct": 0.1}}
    pipeline.execute(PipelineContext("player_ownership", nba_date=date(2026, 12, 25)))

    assert [row.player_id for row in PlayerOwnership.select()] == [1629605]
