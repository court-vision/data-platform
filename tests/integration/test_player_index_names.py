"""PlayerIndex's names, for a source that gives a name and no id we know.

nba.players also holds every player since 2012-13 (the game-history load). The
index knows only today's players (Player.in_play), and a name two of them share
is neither's: an injury on a retired namesake, or on the wrong one of two current
players, is worse than none. espn_injury_status kept this rule, and this test,
until it was retired; the availability and news pipelines match through
PlayerIndex.
"""

from __future__ import annotations

import pytest

from core.settings import settings
from cv_core.db.models.nba.player_profiles import PlayerProfile
from cv_core.db.models.nba.players import Player
from pipelines.availability import PlayerIndex

pytestmark = pytest.mark.integration


def _player(pid: int, name: str, to_year: int | None) -> None:
    Player.create(id=pid, name=name, name_normalized=name.lower())
    PlayerProfile.create(player=pid, to_year=to_year)


def test_a_name_is_a_current_players_and_a_shared_one_is_neither_players(monkeypatch):
    monkeypatch.setattr(settings, "nba_season", "2026-27")  # last season's PlayerIndex year: 2025
    _player(1630162, "Anthony Edwards", to_year=2025)
    _player(1, "Anthony Edwards", to_year=2014)   # a retired namesake: his profile has aged out
    _player(1631114, "Jalen Williams", to_year=2025)
    _player(1631116, "Jalen Williams", to_year=None)  # two current players: the name is neither's

    index = PlayerIndex.load()

    assert index.by_name == {"anthony edwards": 1630162}
    assert index.match(None, "Anthony Edwards") == 1630162
    assert index.match(None, "Jalen Williams") is None
    # Kept apart, for a source that also says which team he is on (the NBA's report).
    assert {name: sorted(ids) for name, ids in index.namesakes.items()} == {
        "jalen williams": [1631114, 1631116],
    }
