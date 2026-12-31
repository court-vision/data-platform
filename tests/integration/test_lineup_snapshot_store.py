"""
`SnapshotStore` against Postgres: a day's write is one transaction, a replace
reports drift against the old rows, and the children go with the header; the
refresh brings stored days in line with ESPN's schedule.
"""

from datetime import date

import pytest

from cv_core.db.models.lineup_snapshots import LineupSnapshot, LineupSnapshotPlayer
from pipelines.lineup_snapshots import LeagueKey, SnapshotStore, TeamDayRecord
from services.facts.transformers.lineup_snapshots import LeagueDiscovery, SnapshotPlayer, TeamLineup

KEY = LeagueKey(provider_league_id="993431466", season=2027)
DAY = date(2026, 12, 20)


def player(pid, slot, name="P"):
    return SnapshotPlayer(player_id=pid, name=f"{name}{pid}", pro_team="BOS", default_position_id=1,
                          lineup_slot_id=slot, eligible_slot_ids=(0, 5, 11, 12), injured=False,
                          injury_status="ACTIVE", applied_total=10.5)


def record(team_id, players, opponent=None, day_points=None, applied=42.0, matchup_period=9):
    return TeamDayRecord(
        lineup=TeamLineup(provider_team_id=team_id, team_name=f"Team {team_id}", applied_stat_total=applied,
                          players=tuple(players)),
        matchup_period_id=matchup_period, opponent_provider_team_id=opponent, day_points=day_points,
    )


@pytest.mark.integration
def test_write_then_replace_reports_drift_and_leaves_no_orphans(integration_db):
    store = SnapshotStore()
    first = store.write_day(KEY, 60, DAY, [record(1, [player(1, 0), player(2, 12)], opponent=2),
                                           record(2, [player(3, 11)], opponent=1)],
                            replace=False, source="pipeline", pipeline_run_id=None)
    assert first.stored == 2 and first.drift == []
    assert store.stored_periods(KEY, 1, 200) == {60}
    assert LineupSnapshotPlayer.select().count() == 3

    # a second nightly write of the same day is a no-op
    again = store.write_day(KEY, 60, DAY, [record(1, [player(1, 0)])], replace=False, source="pipeline",
                            pipeline_run_id=None)
    assert again.stored == 0 and LineupSnapshotPlayer.select().count() == 3

    # a backfill replaces the day: player 2 dropped, player 1 moved to the bench
    replaced = store.write_day(KEY, 60, DAY, [record(1, [player(1, 12)])], replace=True, source="backfill",
                               pipeline_run_id=None)
    assert replaced.stored == 1
    assert replaced.drift == [{"provider_team_id": 1, "scoring_period_id": 60, "players_before": 2,
                               "players_after": 1, "changed": 3}]
    header = LineupSnapshot.get(LineupSnapshot.provider_team_id == 1)
    assert header.source == "backfill" and header.player_count == 1 and header.nba_date == DAY
    assert [(p.player_id, p.lineup_slot_id, p.eligible_slot_ids) for p in header.players] == [(1, 12, [0, 5, 11, 12])]
    assert LineupSnapshotPlayer.select().count() == 2          # team 1's new row + team 2's untouched row
    assert LineupSnapshot.select().count() == 2


@pytest.mark.integration
def test_stored_periods_are_the_leagues_own_days_within_the_bounds(integration_db):
    store = SnapshotStore()
    other = LeagueKey(provider_league_id="1", season=2027)
    for period in (5, 9):
        store.write_day(KEY, period, DAY, [record(1, [player(1, 0)]), record(2, [player(2, 0)])],
                        replace=False, source="pipeline", pipeline_run_id=None)
    store.write_day(other, 7, DAY, [record(1, [player(1, 0)])], replace=False, source="pipeline", pipeline_run_id=None)
    assert store.stored_periods(KEY, 1, 14) == {5, 9}      # one entry per day, whatever the team count
    assert store.stored_periods(KEY, 6, 9) == {9}          # bounds are inclusive
    assert store.stored_periods(other, 1, 14) == {7}
    assert store.stored_periods(LeagueKey(provider_league_id="1", season=2026), 1, 14) == set()


@pytest.mark.integration
def test_a_day_is_written_with_espns_points_when_given(integration_db):
    store = SnapshotStore()
    store.write_day(KEY, 60, DAY, [record(1, [player(1, 0)], day_points=277.0), record(2, [player(2, 0)])],
                    replace=False, source="pipeline", pipeline_run_id=None)
    totals = {r.provider_team_id: float(r.applied_stat_total) for r in LineupSnapshot.select()}
    assert totals == {1: 277.0, 2: 42.0}


def _snapshot_rows(key=KEY):
    return {
        (r.provider_team_id, r.scoring_period_id): (
            float(r.applied_stat_total) if r.applied_stat_total is not None else None,
            r.matchup_period_id, r.opponent_provider_team_id,
        )
        for r in LineupSnapshot.select().where(LineupSnapshot.provider_league_id == key.provider_league_id)
    }


@pytest.mark.integration
def test_refresh_takes_espns_points_and_untags_days_the_league_did_not_score(integration_db):
    store = SnapshotStore()
    other = LeagueKey(provider_league_id="1", season=2027)
    for period, matchup in ((27, 4), (28, 5), (29, 5), (50, 8)):
        store.write_day(KEY, period, DAY, [record(8, [player(1, 0)], opponent=10, applied=285.0, matchup_period=matchup),
                                           record(10, [player(2, 0)], opponent=8, applied=None, matchup_period=matchup)],
                        replace=False, source="pipeline", pipeline_run_id=None)
    store.write_day(other, 28, DAY, [record(8, [player(1, 0)], applied=285.0)], replace=False, source="pipeline",
                    pipeline_run_id=None)
    lineups_before = LineupSnapshotPlayer.select().count()

    discovery = LeagueDiscovery(
        latest_scoring_period=50, final_scoring_period=167, current_matchup_period=8,
        first_scoring_period=28,
        day_points={
            (8, 28): 277.0,      # corrected since the day was stored
            (8, 29): 285.0,      # unchanged
            (10, 28): 0.0,       # stored with no total (no game): ESPN says 0
            (8, 50): 30.0,       # today, still under way: not touched
        },
    )
    result = store.refresh_days(KEY, discovery, below=50)

    assert result.points == 2 and result.untagged == 2
    assert result.changes == [
        {"provider_team_id": 8, "scoring_period_id": 28, "before": 285.0, "after": 277.0},
        {"provider_team_id": 10, "scoring_period_id": 28, "before": None, "after": 0.0},
    ]
    rows = _snapshot_rows()
    assert rows[(8, 27)] == (285.0, None, None) and rows[(10, 27)] == (None, None, None)   # before day 28: untagged
    assert rows[(8, 28)] == (277.0, 5, 10) and rows[(10, 28)] == (0.0, 5, 8)
    assert rows[(8, 29)] == (285.0, 5, 10) and rows[(10, 29)] == (None, 5, 8)   # ESPN silent: left alone
    assert rows[(8, 50)] == (285.0, 8, 10)
    assert _snapshot_rows(other) == {(8, 28): (285.0, 9, None)}                # another league is not touched
    assert LineupSnapshotPlayer.select().count() == lineups_before             # lineups are left alone

    again = store.refresh_days(KEY, discovery, below=50)
    assert (again.points, again.untagged, again.changes) == (0, 0, [])
