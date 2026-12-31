"""The night's run brings earlier nights' box scores up to date with the NBA's game log.

A night is read once, soon after its last game, and the NBA goes on editing:
by 2026-12-03 fourteen players' season totals had moved away from their stored
game rows, and a row one night's run dropped was never looked for again. Each
night's run now reads the season's log up to the night before, a week at a
time back to the season's first night, and stores the lines that differ or are
missing (pipelines/game_log_corrections.py).
"""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
import pytest

from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.players import Player
from services.facts.game_logs import box_score_stats
from pipelines.player_game_stats import PlayerGameStatsPipeline
from schemas.common import ApiStatus

NOV_20 = date(2026, 11, 20)
NOV_29 = date(2026, 11, 29)
NIGHT = date(2026, 12, 3)

PHX_UTA = "0022600229"
NOP_POR = "0022600300"
TONIGHT = "0022600345"

BOOKER, JORDAN, MURPHY, ALLEN = 1626164, 201599, 1630530, 1628960


def _row(player_id: int, name: str, game_id: str, day: date, team: str, minutes: float = 30.0, **stats) -> dict:
    line = dict.fromkeys(
        ("PTS", "REB", "AST", "STL", "BLK", "TOV", "FGM", "FGA", "FG3M", "FG3A", "FTM", "FTA",
         "OREB", "DREB", "PF", "PLUS_MINUS"), 0
    )
    line.update(stats)
    return {
        "GAME_ID": game_id, "GAME_DATE": f"{day.isoformat()}T00:00:00", "PLAYER_ID": player_id,
        "PLAYER_NAME": name, "TEAM_ABBREVIATION": team, "MIN": minutes, **line,
    }


# Devin Booker against Utah as the night's run read it, and as the log has had it since.
BOOKER_ON_THE_NIGHT = _row(BOOKER, "Devin Booker", PHX_UTA, NOV_20, "PHX", 36.4,
                           PTS=31, AST=7, STL=1, TOV=3, FGM=11, FGA=22, FG3M=3, FG3A=8, FTM=6, FTA=6)
BOOKER_CORRECTED = {**BOOKER_ON_THE_NIGHT, "TOV": 4, "FGA": 21}
ALLEN_NOV_20 = _row(ALLEN, "Grayson Allen", PHX_UTA, NOV_20, "PHX", 28.0, PTS=14, FG3M=4, FG3A=9, FGM=5, FGA=11)
MURPHY_NOV_29 = _row(MURPHY, "Trey Murphy III", NOP_POR, NOV_29, "NOP", 35.1, PTS=24, REB=6, FGM=9, FGA=17)
# On for a dead ball: no time, no stats, and a game played.
JORDAN_NOV_29 = _row(JORDAN, "DeAndre Jordan", NOP_POR, NOV_29, "NOP", 0.0)
TONIGHTS_LINE = _row(BOOKER, "Devin Booker", TONIGHT, NIGHT, "PHX", 34.0, PTS=27, FGM=10, FGA=19)


def _game(game_id: str, day: date, home: str, away: str) -> None:
    Game.create(game_id=game_id, game_date=day, season="2026-27", home_team=home, away_team=away, status="final")


def _store(row: dict, day: date) -> None:
    """A line as an earlier night's run stored it."""
    pipeline = PlayerGameStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {}
    pipeline.nba_extractor.get_game_logs = lambda *_: pd.DataFrame([row])
    assert pipeline._run_sync(date_override=day).status == ApiStatus.SUCCESS


def _run(
    season_log: list[dict] | Exception,
    night: date = NIGHT,
    tonight: tuple[dict, ...] = (TONIGHTS_LINE,),
    unreadable_before: date | None = None,
):
    """The night's run, with the season's log as given: each request gets the rows of the nights it asks for.

    With `unreadable_before`, a request that reaches back past that night fails.
    """
    asked: list[tuple] = []

    def get_game_logs_between(season, start, end, timeout=None):
        asked.append((season, start, end))
        if isinstance(season_log, Exception):
            raise season_log
        if unreadable_before is not None and start < unreadable_before:
            raise ConnectionError("Failed to perform, curl: (56) BoringSSL SSL_read: BAD_DECRYPT")
        return pd.DataFrame(
            [row for row in season_log if start <= date.fromisoformat(row["GAME_DATE"][:10]) <= end]
        )

    pipeline = PlayerGameStatsPipeline()
    pipeline.espn_extractor.get_player_data = lambda: {}
    pipeline.nba_extractor.get_game_logs = lambda *_: pd.DataFrame(list(tonight))
    pipeline.nba_extractor.get_game_logs_between = get_game_logs_between
    return pipeline._run_sync(nba_date=night), asked


def _line(player_id: int, game_id: str) -> PlayerGameStats:
    return PlayerGameStats.get((PlayerGameStats.player == player_id) & (PlayerGameStats.game == game_id))


@pytest.fixture
def season(integration_db):
    """Two earlier nights as their runs left them: Booker's line uncorrected, Jordan's never stored."""
    _game(PHX_UTA, NOV_20, "PHX", "UTA")
    _game(NOP_POR, NOV_29, "POR", "NOP")
    _game(TONIGHT, NIGHT, "PHX", "DEN")
    _store(BOOKER_ON_THE_NIGHT, NOV_20)
    _store(ALLEN_NOV_20, NOV_20)
    _store(MURPHY_NOV_29, NOV_29)


LOG = [BOOKER_CORRECTED, ALLEN_NOV_20, MURPHY_NOV_29, JORDAN_NOV_29]


@pytest.mark.integration
def test_a_corrected_line_is_rewritten_and_a_missing_one_stored(season):
    before = {row.id: row.updated_at for row in PlayerGameStats.select()}
    assert _line(BOOKER, PHX_UTA).fpts == 46

    result, asked = _run(LOG)

    assert result.status == ApiStatus.SUCCESS and not result.partial
    # The season's log a week at a time, from the night before (the night is
    # the per-date read's) back to the season's first game night.
    assert asked == [
        ("2026-27", date(2026, 11, 26), date(2026, 12, 2)),
        ("2026-27", NOV_20, date(2026, 11, 25)),
    ]

    booker = _line(BOOKER, PHX_UTA)
    assert (booker.tov, booker.fga, booker.game_date) == (4, 21, NOV_20)
    assert booker.fpts == 45, "recomputed with the line"

    jordan = _line(JORDAN, NOP_POR)
    assert (jordan.game_date, jordan.team_id, jordan.min, jordan.fpts) == (NOV_29, "NOP", 0, 0)
    assert Player.get_by_id(JORDAN).name == "DeAndre Jordan"

    # Tonight's line, the correction and the addition; nothing else was touched.
    assert result.records_processed == 3
    untouched = {_line(ALLEN, PHX_UTA).id, _line(MURPHY, NOP_POR).id}
    assert all(PlayerGameStats.get_by_id(id).updated_at == before[id] for id in untouched)
    assert PlayerGameStats.select().count() == 5


@pytest.mark.integration
def test_a_second_run_finds_nothing_left_to_correct(season):
    _run(LOG)
    stamps = {row.id: row.updated_at for row in PlayerGameStats.select().where(PlayerGameStats.game_date < NIGHT)}

    result, _ = _run(LOG)

    assert result.records_processed == 1
    assert {
        row.id: row.updated_at for row in PlayerGameStats.select().where(PlayerGameStats.game_date < NIGHT)
    } == stamps


@pytest.mark.integration
def test_a_log_that_cannot_be_read_costs_the_corrections_not_the_night(season, measured):
    teammates = tuple(_row(100 + n, f"Teammate {n}", TONIGHT, NIGHT, "PHX", PTS=8) for n in range(8))

    result, asked = _run(
        TimeoutError("HTTPSConnectionPool(host='stats.nba.com'): Read timed out."),
        tonight=(TONIGHTS_LINE, *teammates),
    )

    # A success, so the night is not run again; partial, so the dashboard says why.
    assert result.status == ApiStatus.SUCCESS and result.partial
    assert "season_log_unavailable=1" in result.message
    # A week, then fewer nights, then the newest night twice, and no more.
    assert [(end - start).days + 1 for _, start, end in asked] == [7, 3, 1, 1]
    assert {end for _, _, end in asked} == {NIGHT - timedelta(days=1)}
    assert _line(BOOKER, TONIGHT).pts == 27
    assert _line(BOOKER, PHX_UTA).tov == 3
    # One failure beside a night of lines is nothing to look at.
    assert [point["outcome"] for point in measured("pipeline.whole")] == ["ok"]


@pytest.mark.integration
def test_the_nights_that_were_read_are_corrected_when_the_rest_were_not(season):
    """The newest week is read; nothing that reaches back before Nov 26 is."""
    result, asked = _run(LOG, unreadable_before=date(2026, 11, 26))

    assert result.status == ApiStatus.SUCCESS and result.partial
    assert "season_log_unavailable=1" in result.message
    assert _line(JORDAN, NOP_POR).game_date == NOV_29, "in the week that was read"
    assert _line(BOOKER, PHX_UTA).tov == 3, "in a night that was not"
    # Lines of nights that were not read are not taken for lines the log lacks.
    assert _line(ALLEN, PHX_UTA).pts == 14
    # The week that failed was asked for as fewer nights, then the pass ended.
    assert [(start, end) for _, start, end in asked[1:]] == [
        (NOV_20, date(2026, 11, 25)),
        (date(2026, 11, 23), date(2026, 11, 25)),
        (date(2026, 11, 25), date(2026, 11, 25)),
        (date(2026, 11, 25), date(2026, 11, 25)),
    ]


@pytest.mark.integration
def test_a_fault_in_the_comparison_is_not_the_nights_either(season, monkeypatch):
    def broken(*_args):
        raise RuntimeError("canceling statement due to statement timeout")

    monkeypatch.setattr("pipelines.player_game_stats.stored_lines", broken)

    result, _ = _run(LOG)

    assert result.status == ApiStatus.SUCCESS and result.partial
    assert "season_log_comparison_failed=1" in result.message
    assert _line(BOOKER, TONIGHT).pts == 27


@pytest.mark.integration
def test_a_stored_line_the_log_no_longer_has_is_kept(season):
    result, _ = _run([BOOKER_CORRECTED, MURPHY_NOV_29])

    assert result.status == ApiStatus.SUCCESS and not result.partial
    assert _line(ALLEN, PHX_UTA).pts == 14


@pytest.mark.integration
def test_a_line_stored_under_another_night_is_moved_not_stored_twice(season):
    allen = _line(ALLEN, PHX_UTA)
    PlayerGameStats.update(game_date=date(2026, 11, 25)).where(PlayerGameStats.id == allen.id).execute()

    result, _ = _run(LOG)

    assert result.status == ApiStatus.SUCCESS and not result.partial
    moved = _line(ALLEN, PHX_UTA)
    assert (moved.id, moved.game_date, moved.pts) == (allen.id, NOV_20, 14)
    assert PlayerGameStats.select().where(PlayerGameStats.player == ALLEN).count() == 1


@pytest.mark.integration
def test_a_line_the_table_refuses_costs_only_that_line(season):
    """A team nba.teams does not have: a foreign key error on that row, and the rest are stored."""
    stray = _row(1, "Nobody Known", NOP_POR, NOV_29, "XXX", 12.0, PTS=4)

    result, _ = _run([stray, BOOKER_CORRECTED, JORDAN_NOV_29])

    assert result.status == ApiStatus.SUCCESS and result.partial
    assert "correction_failed=1" in result.message
    assert _line(BOOKER, PHX_UTA).tov == 4
    assert _line(JORDAN, NOP_POR).min == 0
    assert not PlayerGameStats.select().where(PlayerGameStats.player == 1).exists()


@pytest.mark.integration
def test_the_night_itself_is_never_rewritten_from_the_season_log(season):
    """Were the season's log to carry tonight at an earlier moment, tonight's own read stands."""
    earlier_moment = {**TONIGHTS_LINE, "PTS": 19, "FGM": 7, "FGA": 15}

    result, _ = _run(LOG + [earlier_moment])

    assert result.status == ApiStatus.SUCCESS
    assert _line(BOOKER, TONIGHT).pts == 27


@pytest.mark.integration
def test_the_pass_goes_back_to_the_seasons_first_fantasy_night_and_no_further(season):
    """Not to the preseason, and not to a season before."""
    _game("0012600005", date(2026, 10, 8), "PHX", "LAL")
    Game.create(
        game_id="0022501180", game_date=date(2026, 4, 10), season="2025-26",
        home_team="PHX", away_team="LAL", status="final",
    )

    _, asked = _run(LOG)

    assert min(start for _, start, _ in asked) == NOV_20


@pytest.mark.integration
def test_the_seasons_first_night_has_nothing_to_compare(integration_db):
    _game(TONIGHT, NIGHT, "PHX", "DEN")

    result, asked = _run([])

    assert result.status == ApiStatus.SUCCESS and not result.partial
    assert asked == [] and result.records_processed == 1


# ---------------------------------------------------------------------------
# The Cup final, 2026-12-11: played on a night with no other game, three days
# after its teams were known. No run stored it and no schedule read (weekly)
# had brought its game, so its lines arrived by the next game night's pass
# with no game to hang on, and read as regular-season games to whatever tells
# the two apart by the game id.
# ---------------------------------------------------------------------------

SAS_BOS = "0062600001"
DEC_11 = date(2026, 12, 11)
DEC_12 = date(2026, 12, 12)
DEC_12_GAME = "0022600361"

WEMBANYAMA, CASTLE, TATUM = 1641705, 1642264, 1628369


def _final(player_id: int, name: str, team: str, **stats) -> dict:
    row = _row(player_id, name, SAS_BOS, DEC_11, team, 32.0, **stats)
    row["MATCHUP"] = "SAS vs. BOS" if team == "SAS" else "BOS @ SAS"
    return row


WEMBANYAMA_FINAL = _final(WEMBANYAMA, "Victor Wembanyama", "SAS", PTS=30, REB=11, BLK=3, TOV=2, FGM=11, FGA=20, FTM=8, FTA=9)
CASTLE_FINAL = _final(CASTLE, "Stephon Castle", "SAS", PTS=15, AST=6, FGM=6, FGA=13, FTM=3, FTA=4)
TATUM_FINAL = _final(TATUM, "Jayson Tatum", "BOS", PTS=14, REB=8, FGM=5, FGA=16, FG3M=2, FG3A=8, FTM=2, FTA=2)
THE_FINAL = [WEMBANYAMA_FINAL, CASTLE_FINAL, TATUM_FINAL]
DEC_12_LINE = _row(BOOKER, "Devin Booker", DEC_12_GAME, DEC_12, "PHX", 34.0, PTS=27, FGM=10, FGA=19)


def _stored_without_its_game(row: dict) -> PlayerGameStats:
    """A line as the pass of 2026-12-12 stored it: nba.games had no such game, so the line has none."""
    Player.upsert_player(player_id=row["PLAYER_ID"], name=row["PLAYER_NAME"])
    line = PlayerGameStats.upsert_game_stats(
        player_id=row["PLAYER_ID"], game_date=DEC_11, stats=box_score_stats(row),
        team_id=row["TEAM_ABBREVIATION"], game_id=row["GAME_ID"],
    )
    assert (line.game_id, line.season, line.season_type) == (None, None, None)
    return PlayerGameStats.get_by_id(line.id)


def _the_night_after(season_log: list[dict]):
    return _run(season_log, night=DEC_12, tonight=(DEC_12_LINE,))


@pytest.fixture
def after_the_final(season):
    _game(DEC_12_GAME, DEC_12, "PHX", "DEN")
    return [_stored_without_its_game(WEMBANYAMA_FINAL), _stored_without_its_game(TATUM_FINAL)]


@pytest.mark.integration
def test_the_cup_final_gets_its_game_from_its_lines_and_the_lines_get_their_game(after_the_final):
    wembanyama, tatum = after_the_final

    result, _ = _the_night_after(LOG + THE_FINAL)

    assert result.status == ApiStatus.SUCCESS and not result.partial
    final = Game.get_by_id(SAS_BOS)
    assert (final.game_date, final.season, final.season_type, final.status) == (DEC_11, "2026-27", "cup_final", "final")
    # Each score is the sum of its players' points, as the history load has it.
    assert (final.home_team_id, final.home_score, final.away_team_id, final.away_score) == ("SAS", 45, "BOS", 14)

    for stored, row in ((wembanyama, WEMBANYAMA_FINAL), (tatum, TATUM_FINAL)):
        line = _line(row["PLAYER_ID"], SAS_BOS)
        assert line.id == stored.id, "the line it had, linked: not a second one"
        assert (line.season, line.season_type, line.game_date) == ("2026-27", "cup_final", DEC_11)
        assert (line.pts, line.fpts, line.game_log_says) == (stored.pts, stored.fpts, None)
    # A line of the final the table never had is stored with its game from the start.
    assert _line(CASTLE, SAS_BOS).season_type == "cup_final"
    assert PlayerGameStats.select().where(PlayerGameStats.game_date == DEC_11).count() == 3
    assert not PlayerGameStats.select().where(PlayerGameStats.game.is_null()).exists()


@pytest.mark.integration
def test_once_linked_the_final_is_not_written_again(after_the_final):
    _the_night_after(LOG + THE_FINAL)
    final = Game.get_by_id(SAS_BOS).updated_at
    stamps = {row.id: row.updated_at for row in PlayerGameStats.select().where(PlayerGameStats.game_date == DEC_11)}

    result, _ = _the_night_after(LOG + THE_FINAL)

    assert result.status == ApiStatus.SUCCESS and not result.partial
    assert Game.get_by_id(SAS_BOS).updated_at == final
    assert {
        row.id: row.updated_at for row in PlayerGameStats.select().where(PlayerGameStats.game_date == DEC_11)
    } == stamps


@pytest.mark.integration
def test_a_final_the_schedule_brought_is_left_as_the_schedule_has_it(after_the_final):
    """The weekly schedule read gets there first: its teams and score stand, and the lines are linked to it."""
    Game.create(
        game_id=SAS_BOS, game_date=DEC_11, season="2026-27", home_team="BOS", away_team="SAS",
        status="final", home_score=101, away_score=110,
    )

    result, _ = _the_night_after(LOG + THE_FINAL)

    assert result.status == ApiStatus.SUCCESS and not result.partial
    final = Game.get_by_id(SAS_BOS)
    assert (final.home_team_id, final.home_score, final.away_team_id, final.away_score) == ("BOS", 101, "SAS", 110)
    assert _line(WEMBANYAMA, SAS_BOS).pts == 30 and _line(TATUM, SAS_BOS).pts == 14


@pytest.mark.integration
def test_a_number_from_the_box_score_stays_when_its_line_is_linked(after_the_final):
    wembanyama, _ = after_the_final
    PlayerGameStats.update(tov=3, game_log_says={"tov": 2}).where(PlayerGameStats.id == wembanyama.id).execute()

    _the_night_after(LOG + THE_FINAL)

    line = _line(WEMBANYAMA, SAS_BOS)
    assert (line.tov, line.game_log_says, line.season_type) == (3, {"tov": 2}, "cup_final")


@pytest.mark.integration
def test_a_final_the_log_has_one_teams_lines_of_waits_a_night(after_the_final):
    """No game is made of half a final. Its lines stay as they were, and the night is not failed for it."""
    wembanyama, _ = after_the_final

    result, _ = _the_night_after(LOG + [WEMBANYAMA_FINAL, CASTLE_FINAL])

    assert result.status == ApiStatus.SUCCESS and not result.partial
    assert not Game.select().where(Game.game_id == SAS_BOS).exists()
    line = PlayerGameStats.get_by_id(wembanyama.id)
    assert (line.game_id, line.updated_at) == (None, wembanyama.updated_at)


@pytest.mark.integration
def test_a_regular_season_game_the_schedule_lacks_is_not_made_here(season):
    """game_schedule marks those final under its own rules: the line waits without a game, and is not rewritten."""
    _game(DEC_12_GAME, DEC_12, "PHX", "DEN")
    unscheduled = _row(MURPHY, "Trey Murphy III", "0022600355", DEC_11, "NOP", 31.0, PTS=18, FGM=7, FGA=15)
    unscheduled["MATCHUP"] = "NOP vs. POR"

    _the_night_after(LOG + [unscheduled])
    stored = PlayerGameStats.get((PlayerGameStats.player == MURPHY) & (PlayerGameStats.game_date == DEC_11))
    result, _ = _the_night_after(LOG + [unscheduled])

    assert result.status == ApiStatus.SUCCESS and not result.partial
    assert not Game.select().where(Game.game_id == "0022600355").exists()
    again = PlayerGameStats.get_by_id(stored.id)
    assert (again.game_id, again.pts, again.updated_at) == (None, 18, stored.updated_at)

    # The night the schedule has it, the line is linked.
    _game("0022600355", DEC_11, "NOP", "POR")
    _the_night_after(LOG + [unscheduled])
    assert _line(MURPHY, "0022600355").id == stored.id
