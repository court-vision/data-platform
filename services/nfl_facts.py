"""
A season of football as the tables of schema `nfl` hold it, read from nflverse and, where asked, ESPN.

One way in for the nightly pipeline (`pipelines/nfl_stats.py`), its backfills and the files the model is fitted on
(`scripts/nfl_history.py`), so that all three say the same of a week. The rules are `pipelines/transformers/nfl.py`'s.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass

from pipelines.extractors.espn_nfl import EspnNflExtractor
from pipelines.extractors.nflverse import NflverseExtractor, NotPublished
from pipelines.transformers import nfl

#: The first season read. The model is fitted from here on, and nobody has checked the files of the ones before
SEASONS_FROM = 2012
#: ESPN serves its projections of past weeks from this season on
ESPN_LINES_FROM = 2019
#: nflverse counts snaps from this season on (its file of the one before is broken)
SNAPS_FROM = 2013


@dataclass(frozen=True)
class Everybody:
    """The two files that are not one season's: who has ever played, and every game."""

    players: list[dict]
    games: list[dict]

    @classmethod
    def read(cls, source: NflverseExtractor, since: int) -> "Everybody":
        players = [row for row in source.rows("players/players", nfl.PLAYER_COLUMNS) if row["espn_id"]]
        games = [row for row in source.rows("schedules/games", nfl.GAME_COLUMNS) if int(row["season"]) >= since]
        return cls(players, games)


@dataclass(frozen=True)
class Season:
    players: list[dict]
    games: list[dict]
    player_weeks: list[dict]
    week_reports: list[dict]


def espn_lines(season: int, espn: EspnNflExtractor) -> nfl.Lines:
    """ESPN's projection of every week of a season, where it has them."""
    if season < ESPN_LINES_FROM:
        return {}
    return nfl.espn_lines(espn.players(season, range(1, nfl.WEEKS + 1)), season)


def read_season(season: int, everybody: Everybody, source: NflverseExtractor, lines: nfl.Lines) -> Season:
    """Everything of one season, with ESPN's projections of it (`lines`) on the reports. Until a game of it is final, a
    file of the season that nflverse hasn't published is nothing yet."""
    games = nfl.games_from_nflverse(everybody.games, [season])
    begun = any(game["status"] == 3 for game in games)

    def rows(file: str, columns: Sequence[str]) -> Iterable[dict]:
        try:
            return source.rows(f"{file}_{season}", columns)
        except NotPublished:
            if begun:
                raise
            return ()

    rosters = [row for row in rows("weekly_rosters/roster_weekly", nfl.ROSTER_COLUMNS) if row["position"] in nfl.POSITIONS]
    ids = nfl.Ids.of(everybody.players, rosters)
    players = nfl.players_from_nflverse(everybody.players, rosters, ids)
    slate = nfl.Slate(games)
    snaps = rows("snap_counts/snap_counts", nfl.SNAP_COLUMNS) if season >= SNAPS_FROM else ()
    stats = list(rows("stats_player/stats_player_week", nfl.STATS_COLUMNS))
    weeks = nfl.player_weeks(stats, snaps, rosters, players, slate, ids)
    defenses = nfl.defense_weeks(rows("stats_team/stats_team_week", nfl.TEAM_COLUMNS), stats, slate)
    reports = nfl.week_reports(rosters, rows("injuries/injuries", nfl.INJURY_COLUMNS), _charts(season, rows, slate, ids),
                               [row for row in everybody.games if int(row["season"]) == season], lines, slate, ids, weeks)
    return Season(players, games, weeks + defenses, reports)


def _charts(season: int, rows: Callable[[str, Sequence[str]], Iterable[dict]], slate: nfl.Slate, ids: nfl.Ids) -> dict[nfl.Key, int]:
    if season < nfl.DAILY_CHARTS_FROM:
        return nfl.weekly_charts(rows("depth_charts/depth_charts", nfl.WEEKLY_CHART_COLUMNS), ids)
    return nfl.daily_charts(rows("depth_charts/depth_charts", nfl.DAILY_CHART_COLUMNS), season, slate, ids)


def merge_players(seasons: Sequence[list[dict]]) -> list[dict]:
    """One row a player from several seasons' lists, the later season's word where both have one."""
    out: dict[int, dict] = {}
    for players in seasons:
        for player in players:
            kept = out.get(player["id"], {})
            out[player["id"]] = {**kept, **{k: v for k, v in player.items() if v is not None or k not in kept}}
    return list(out.values())
