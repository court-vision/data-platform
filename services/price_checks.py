"""
The little checks on prices: that a board stored in the morning, and tonight's prices through the day, have everyone
in them. Both write what they are given, so a board of half the league is stored like any other and nobody is told.

Each records to the metrics proxy (the repo moxie), which keeps it, shows it on the dashboard's Metrics page and alerts
by the rule beside it. Nothing here stops a write, and nothing may read a check back to decide anything.

Both are declared here, in one module, for a reason: this service runs as two processes (main.py and main_public.py),
each says what it measures when it starts, and the proxy goes by the last list it was told. A metric that only one of
the two knew would be taken off when the other started.
"""

from __future__ import annotations

from collections import Counter
from typing import TYPE_CHECKING

from metrics_client import check

from cv_core.db.models.nba.daily_rankings import SOURCE_CV, SOURCE_ESPN
from services.engine_client import PricedNight

if TYPE_CHECKING:       # it imports the pipelines, and one of them records here
    from services.night_prices import ToPrice

BOARD = check(
    "board.prices", "A board stored in the morning has the players that a board has", subject="board", level="warning",
    title="A board was stored with players missing",
    do="Open the morning's daily_rankings run on the Pipelines page. One of ours: see whether the live projection before "
       "it came out short too. One of ESPN's: its list may be short today, or have changed its shape. Once that is "
       "right, press Run on the pipeline: it stores the day's boards again.")
# The least a board has by its source: 15 for each of the 30 teams on ours, which has had about 530 (December 2026), and
# most of the 400 that ESPN ranks
FEWEST = {SOURCE_CV: 450, SOURCE_ESPN: 350}

NIGHT = check(
    "night.prices", "Everyone on a team still to play tonight has a price", level="warning", in_a_row_of=2,
    title="Tonight's prices are missing players",
    do="The point's detail names the teams and the players. See on the Model page whether the engine has tonight's games "
       "and this morning's projection, then press Reprice now.")
FEWEST_OF_A_TEAM = 10       # a team has had about 17
MOST_WITHOUT = 10           # a trade on the day leaves a few without: their new team may not play tonight


def board_stored(source: str, board: str, players: int) -> bool:
    return BOARD(players >= FEWEST[source], saw=players, why=f"{players} players, and the least is {FEWEST[source]}",
                 board=f"{source} {board}")


def night_priced(asked: ToPrice, night: PricedNight) -> bool:
    """Whether the engine priced the night that it was asked for. One who has a game and no team isn't missed: the engine
    says so itself (`teamless`)."""
    of_team = Counter(price.team for price in night.prices)
    short = [team for team in asked.teams if of_team[team] < FEWEST_OF_A_TEAM]
    without = sorted({*asked.players} - {price.player_id for price in night.prices} - {*night.teamless})
    return NIGHT(not short and len(without) <= MOST_WITHOUT, saw=len(night.prices),
                 why="a team is short of prices" if short else "players without a price",
                 detail={"teams": short, "players": without} if short or without else None)
