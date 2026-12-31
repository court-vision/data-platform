"""
The live-projection pipeline against Postgres: what a morning stores under
source `cv_live`, when it waits for last night, and what a later tick or a
forced run does to a stored day.

The morning is Nov 9, 2025. DEN and BOS have met four times, two days apart,
the last on the 7th, and meet six more times from the 9th.

The rows are the pricing engine's. Here the engine is the stand-in of
tests/engine_standin.py, which answers from this database in the engine's shape,
with plain figures in place of a model's. So these tests hold when this platform
asks, what it asks for and how it stores the answer. What the engine reads of a
season (the box scores, the feed's verdicts, the notes that still hold) and what
it makes of it are tested in the features repository.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

import pytest
from typestry import features

from core.settings import settings
from db.base import db
from cv_core.db.models.nba import PlayerHistory, PlayerProfile, PlayerProjection, ProjectionAdjustment
from db.models.nba import MorningInputs
from cv_core.db.models.nba.availability import PlayerAvailability
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.players import Player
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines import live_projection
from pipelines.live_projection import BOX_SCORES_PIPELINE, SOURCE, LiveProjectionPipeline, stored_on
from schemas.common import ApiStatus
from services.facts.projection_shapes import LINE_KEYS, season_label, season_start
from tests.engine_standin import CHANCE, VERSION, expand
from tests.schema import without

pytestmark = pytest.mark.integration

SEASON = settings.nba_season
YEAR = season_start(SEASON)
LAST_SEASON = season_label(YEAR - 1)
PRESEASON = date(YEAR, 10, 20)
PLAYED = [date(YEAR, 11, d) for d in (1, 3, 5, 7)]
TODAY = date(YEAR, 11, 9)
AHEAD = [TODAY + timedelta(days=2 * i) for i in range(6)]
LAST_NIGHT = PLAYED[-1]

STAR, STARTER, BENCH, WAITING, GONE, CELTIC, UNPROJECTED = 201, 202, 203, 204, 205, 301, 302
PER_MINUTE = {"pts": 0.66, "reb": 0.2, "ast": 0.15, "stl": 0.03, "blk": 0.02, "tov": 0.06,
              "fgm": 0.24, "fga": 0.5, "fg3m": 0.06, "fg3a": 0.16, "ftm": 0.12, "fta": 0.15}


def _game_id(n: int) -> str:
    return f"002{YEAR % 100:02d}{n:05d}"


def _box(pid: int, team: str, game: int, day: date, minutes: int) -> None:
    stats = {k: int(round(v * minutes)) for k, v in PER_MINUTE.items()}
    PlayerGameStats.create(player=pid, team=team, game=_game_id(game), game_date=day, min=minutes, fpts=0, **stats)


def _project(pid: int, minutes: float, games: int = 70, source: str = "cv") -> None:
    line = {k: round(v * minutes, 2) for k, v in PER_MINUTE.items()} | {"min": minutes}
    PlayerProjection.record_projection(player_id=pid, season=SEASON, as_of_date=PRESEASON, line=line,
                                       projected_gp=games, source=source)


@pytest.fixture(autouse=True)
def morning(clean_integration_tables, monkeypatch, engine):
    db.execute_sql("""
        TRUNCATE TABLE nba.projection_adjustments, nba.player_projections, nba.player_history, nba.player_profiles
        RESTART IDENTITY CASCADE
    """)
    now = datetime.utcnow()
    roster = ((STAR, "Star", "DEN", 34), (STARTER, "Starter", "DEN", 30), (BENCH, "Bench", "DEN", 12),
              (WAITING, "Waiting", "DEN", 28), (GONE, "Gone", "BOS", 30), (CELTIC, "Celtic", "BOS", 32),
              (UNPROJECTED, "Unprojected", "BOS", 18))
    for pid, name, team, minutes in roster:
        Player.create(id=pid, name=name, name_normalized=name.lower())
        PlayerProfile.create(player=pid, team=team, updated_at=now)
        if pid != UNPROJECTED:
            _project(pid, float(minutes))
    PlayerHistory.create(player_id=BENCH, season=LAST_SEASON, player_name="Bench", team="DEN", age=20.4,
                         from_year=YEAR - 1, gp=60, min=700)

    for n, day in enumerate(PLAYED + AHEAD):
        Game.create(game_id=_game_id(n), game_date=day, season=SEASON, home_team="DEN", away_team="BOS",
                    status="final" if day < TODAY else "scheduled")
    for n, day in enumerate(PLAYED):
        if n < 2:
            _box(STAR, "DEN", n, day, 34)          # the star has missed the last two
        _box(STARTER, "DEN", n, day, 30)
        _box(BENCH, "DEN", n, day, 12 if n < 2 else 24)
        _box(CELTIC, "BOS", n, day, 32)
        _box(UNPROJECTED, "BOS", n, day, 18)

    # The feed has the star out with a return date; the curated notes write one season off
    PlayerAvailability.create(player=STAR, game_date=TODAY, verdict="out", expected_return=AHEAD[2])
    ProjectionAdjustment.record(GONE, SEASON, kind="injury_current", games=0, note="Achilles", author="test")
    _clock(monkeypatch, 6)
    yield


def _clock(monkeypatch, hour: int, day: date = TODAY) -> None:
    monkeypatch.setattr(live_projection, "now_eastern", lambda: datetime(day.year, day.month, day.day, hour, 0))
    monkeypatch.setattr(live_projection, "today_et", lambda now=None: day)


def _run(force: bool = False):
    return LiveProjectionPipeline()._run_sync(options={"force": True} if force else None)


def _rows(day: date = TODAY) -> dict[int, PlayerProjection]:
    return {
        r.player_id: r
        for r in PlayerProjection.select().where(
            (PlayerProjection.source == SOURCE) & (PlayerProjection.as_of_date == day))
    }


def test_a_morning_stores_a_line_per_game_left_for_everyone():
    result = _run()

    assert result.status == ApiStatus.SUCCESS and result.records_processed == 7
    rows = _rows()
    assert set(rows) == {STAR, STARTER, BENCH, WAITING, GONE, CELTIC, UNPROJECTED}
    assert stored_on(SEASON, TODAY) == 7

    star = rows[STAR]
    assert star.season == SEASON and star.pipeline_run_id is not None
    assert star.raw["team"] == "DEN" and star.raw["prior"] == "cv"
    assert star.raw["version"] == f"{VERSION}+status-fixed"
    assert set(star.raw["rates"]) == set(LINE_KEYS)
    # Out until the return date the feed gives: nothing in the first two games
    games = expand(star.raw["timeline"], AHEAD)
    assert [g.chance for g in games] == [0.0] * 2 + [CHANCE] * 4
    assert star.raw["games"] == pytest.approx(4 * CHANCE) and star.projected_gp == 4
    assert star.raw["parts"]["known"] == {"out_next": True, "out_for_season": False,
                                          "return_date": AHEAD[2].isoformat()}
    assert (float(star.min), float(star.pts)) == (34.0, 22.44)

    # The season written off: no games, and still the line he would play
    assert rows[GONE].projected_gp == 0 and rows[GONE].raw["games"] == 0.0 and float(rows[GONE].min) == 30.0
    # Projected before the season and yet to play in it
    assert rows[WAITING].raw["parts"]["not_yet_played"] is True and float(rows[WAITING].min) == 28.0
    # Nothing projected him: this season's games alone
    assert rows[UNPROJECTED].raw["parts"]["prior_minutes"] is None and float(rows[UNPROJECTED].min) == 18.0
    # The preseason snapshots are untouched
    assert PlayerProjection.select().where(PlayerProjection.source == "cv").count() == 6


def test_the_days_projection_is_kept_and_a_forced_run_rebuilds_it():
    _run()
    first = {pid: r.id for pid, r in _rows().items()}
    # A snapshot row left for a player the model no longer returns
    Player.create(id=999, name="Ghost", name_normalized="ghost")
    PlayerProjection.record_projection(player_id=999, season=SEASON, as_of_date=TODAY, line={"min": 10},
                                       source=SOURCE)

    again = _run()
    assert again.status == ApiStatus.SUCCESS and again.records_processed == 0
    assert 999 in _rows()

    PlayerAvailability.update(expected_return=AHEAD[4]).where(PlayerAvailability.player == STAR).execute()
    forced = _run(force=True)

    assert forced.status == ApiStatus.SUCCESS and forced.records_processed == 7
    rows = _rows()
    assert set(rows) == set(first) and rows[STARTER].id == first[STARTER]
    assert rows[STAR].raw["parts"]["known"]["return_date"] == AHEAD[4].isoformat()
    assert rows[STAR].raw["games"] < 2


def test_it_waits_for_last_nights_box_scores_until_late_morning(monkeypatch):
    PlayerGameStats.delete().where(PlayerGameStats.game_date == LAST_NIGHT).execute()

    waiting = _run()
    assert waiting.status == ApiStatus.ERROR and LAST_NIGHT.isoformat() in (waiting.error or "")
    assert stored_on(SEASON, TODAY) == 0

    _clock(monkeypatch, live_projection.WAIT_UNTIL_HOUR_ET)
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 7


def _rebuild():
    """What a note saved in the projections editor runs."""
    return LiveProjectionPipeline()._run_sync(options={"rebuild": True})


def test_a_notes_rebuild_before_last_night_is_in_stores_nothing_for_the_morning_to_keep(monkeypatch):
    # Saved after the day turned, before the box scores landed: a snapshot built now
    # would be kept by the morning's run all day, short of last night's games
    PlayerGameStats.delete().where(PlayerGameStats.game_date == LAST_NIGHT).execute()

    early = _rebuild()
    assert early.status == ApiStatus.SUCCESS and early.records_processed == 0
    assert stored_on(SEASON, TODAY) == 0

    # The same rebuild once the morning has stopped waiting builds the day
    _clock(monkeypatch, live_projection.WAIT_UNTIL_HOUR_ET)
    assert _rebuild().records_processed == 7 and stored_on(SEASON, TODAY) == 7


def test_a_notes_rebuild_replaces_a_stored_morning():
    _run()
    PlayerAvailability.update(expected_return=AHEAD[4]).where(PlayerAvailability.player == STAR).execute()
    # The stored morning passed the wait; a batch started since does not hold the rebuild
    PipelineRun.create(pipeline_name=BOX_SCORES_PIPELINE, started_at=datetime.utcnow(), status="running")

    rebuilt = _rebuild()
    assert rebuilt.status == ApiStatus.SUCCESS and rebuilt.records_processed == 7
    assert _rows()[STAR].raw["parts"]["known"]["return_date"] == AHEAD[4].isoformat()


def test_it_waits_for_a_box_score_batch_that_is_not_done_and_a_forced_run_does_not():
    started = datetime.utcnow() - timedelta(minutes=2)
    PipelineRun.create(pipeline_name=BOX_SCORES_PIPELINE, started_at=started, status="running")

    waiting = _run()
    assert waiting.status == ApiStatus.ERROR and "box-score batch" in (waiting.error or "")
    assert stored_on(SEASON, TODAY) == 0

    assert _run(force=True).status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 7


def test_a_box_score_batch_left_marked_running_holds_the_projection_until_a_later_one_gets_through():
    long_ago = datetime.utcnow() - timedelta(hours=5)
    PipelineRun.create(pipeline_name=BOX_SCORES_PIPELINE, started_at=long_ago, status="running")

    waiting = _run()
    assert waiting.status == ApiStatus.ERROR and "never finished" in (waiting.error or "")
    assert stored_on(SEASON, TODAY) == 0

    now = datetime.utcnow()
    PipelineRun.create(pipeline_name=BOX_SCORES_PIPELINE, started_at=now, completed_at=now, status="success")
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 7


def test_box_scores_read_while_their_batch_was_writing_are_not_projected_from(monkeypatch):
    read = live_projection.games_missing

    def read_while_the_batch_runs(season, last_night):
        missing = read(season, last_night)
        now = datetime.utcnow()
        PipelineRun.create(pipeline_name=BOX_SCORES_PIPELINE, started_at=now, completed_at=now, status="success")
        return missing

    monkeypatch.setattr(live_projection, "games_missing", read_while_the_batch_runs)
    waiting = _run()
    assert waiting.status == ApiStatus.ERROR and "was writing while" in (waiting.error or "")
    assert stored_on(SEASON, TODAY) == 0

    # The next tick reads with nothing writing under it
    monkeypatch.setattr(live_projection, "games_missing", read)
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 7


# ---- the engine builds it -------------------------------------------------------------------------


def test_the_engine_is_asked_for_the_morning_everybody_is_shown(monkeypatch, engine):
    assert _run().status == ApiStatus.SUCCESS
    # live, the analyst's notes are read under the ones written by hand
    assert engine.asked == [(features.MORNING.path, {
        "season": SEASON, "as_of": TODAY.isoformat(), "notes": ["analyst"], "inputs": True})]
    run_ids = {row.pipeline_run_id for row in _rows().values()}
    assert len(run_ids) == 1 and None not in run_ids

    # in shadow, the notes written by hand alone
    monkeypatch.setattr(settings, "analyst_live", False)
    assert _run(force=True).status == ApiStatus.SUCCESS
    assert engine.mornings() == [["analyst"], ["hand"]]
    assert {row.pipeline_run_id for row in _rows().values()}.isdisjoint(run_ids)

    # a later tick keeps the day, and a day out of season is not asked about either
    _run()
    PlayerGameStats.delete().execute()
    _run(force=True)
    assert len(engine.asked) == 2


def test_a_morning_the_engine_cannot_build_fails_the_run_and_the_next_tick_builds_it(engine):
    engine.down = "features_http_503"

    failed = _run()
    assert failed.status == ApiStatus.ERROR and "features_http_503" in (failed.error or "")
    assert stored_on(SEASON, TODAY) == 0             # nothing here stands in for it

    engine.down = None
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 7


def test_what_the_morning_was_built_from_is_stored_with_its_rows(monkeypatch, engine):
    sent = []
    engine.edit = lambda answer: sent.append(answer["inputs"]) or answer
    assert _run().status == ApiStatus.SUCCESS

    kept = MorningInputs.get()
    assert (kept.season, kept.as_of_date, kept.notes) == (SEASON, TODAY, "analyst")
    # the engine's own document, whole, under the run that stored the rows built from it
    assert kept.inputs == sent[0] and len(kept.inputs["lines"]) == 18
    assert {row.pipeline_run_id for row in _rows().values()} == {kept.pipeline_run_id}

    # one a day, replaced with the rows it goes with, and saying whose notes they read
    monkeypatch.setattr(settings, "analyst_live", False)
    ProjectionAdjustment.record(STARTER, SEASON, kind="role", minutes=20, note="bench", author="test", scope="season",
                                review_date=TODAY + timedelta(days=7))
    assert _run(force=True).status == ApiStatus.SUCCESS
    again = MorningInputs.get()
    assert MorningInputs.select().count() == 1 and again.notes == "hand"
    assert again.inputs == sent[1] != kept.inputs and again.created_at > kept.created_at
    assert {row.pipeline_run_id for row in _rows().values()} == {again.pipeline_run_id} != {kept.pipeline_run_id}


def test_rows_and_what_they_were_built_from_are_stored_together_or_not_at_all(monkeypatch):
    assert _run().status == ApiStatus.SUCCESS
    before = {pid: row.pipeline_run_id for pid, row in _rows().items()}

    def lost(*_args, **_kwargs):
        raise RuntimeError("the connection went away")

    monkeypatch.setattr(MorningInputs, "insert", lost)
    assert _run(force=True).status == ApiStatus.ERROR
    assert {pid: row.pipeline_run_id for pid, row in _rows().items()} == before


def _wrong_day(answer: dict) -> dict:
    return {**answer, "as_of": LAST_NIGHT.isoformat()}


def _a_row_of_another_season(answer: dict) -> dict:
    answer["builds"]["analyst"]["rows"][0]["season"] = LAST_SEASON
    return answer


def _a_build_not_asked_for(answer: dict) -> dict:
    answer["builds"] = {"hand": answer["builds"]["analyst"]}
    return answer


def _nobody(answer: dict) -> dict:
    answer["builds"]["analyst"]["rows"] = []
    return answer


def _without_what_it_read(answer: dict) -> dict:
    del answer["inputs"]
    return answer


@pytest.mark.parametrize("edit, why", [
    (_wrong_day, "features_wrong_morning"),
    (_a_row_of_another_season, "features_malformed_response"),
    (_a_build_not_asked_for, "features_malformed_response"),
    (_nobody, "features_empty_build"),
    (_without_what_it_read, "features_malformed_response"),
], ids=["another day", "a row of another season", "another build", "no rows", "nothing of what it read"])
def test_an_answer_that_is_not_the_morning_asked_for_replaces_nothing(engine, edit, why):
    assert _run().status == ApiStatus.SUCCESS
    stored = {pid: (row.id, row.pipeline_run_id) for pid, row in _rows().items()}

    engine.edit = edit
    failed = _run(force=True)

    assert failed.status == ApiStatus.ERROR and why in (failed.error or "")
    assert {pid: (row.id, row.pipeline_run_id) for pid, row in _rows().items()} == stored


def test_box_scores_the_engine_read_while_their_batch_was_writing_are_not_stored(engine):
    # The engine reads the tables a moment after this run checked them: a batch that ran in
    # between may have left it rows of both nights

    def the_batch_runs(answer: dict) -> dict:
        now = datetime.utcnow()
        PipelineRun.create(pipeline_name=BOX_SCORES_PIPELINE, started_at=now, completed_at=now, status="success")
        return answer

    engine.edit = the_batch_runs
    waiting = _run()
    assert waiting.status == ApiStatus.ERROR and "was writing while" in (waiting.error or "")
    assert stored_on(SEASON, TODAY) == 0

    # The next tick is answered with nothing writing under the engine's read
    engine.edit = None
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 7

    # A stored morning passed the wait: its rebuild, like a forced run, takes what the engine read
    engine.edit = the_batch_runs
    assert _rebuild().records_processed == 7


@pytest.mark.parametrize("force", [False, True], ids=["tick", "forced"])
def test_nothing_is_stored_before_the_day_turns(monkeypatch, force):
    _clock(monkeypatch, 1)
    result = _run(force=force)
    assert result.status == ApiStatus.SUCCESS
    assert (result.records_processed, result.records_skipped) == (0, 1)
    assert stored_on(SEASON, TODAY) == 0


def test_with_no_game_played_or_none_left_there_is_nothing_to_project(engine):
    Game.delete().where(Game.game_date >= TODAY).execute()
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 0

    # a game that is not of the regular season is no morning to project
    Game.create(game_id=f"001{YEAR % 100:02d}00001", game_date=AHEAD[0], season=SEASON, home_team="DEN",
                away_team="BOS", status="scheduled")
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 0

    Game.create(game_id=_game_id(99), game_date=AHEAD[0], season=SEASON, home_team="DEN", away_team="BOS",
                status="scheduled")
    PlayerGameStats.delete().execute()
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 0
    assert engine.asked == []


def test_espns_projection_is_the_prior_where_court_vision_has_none():
    PlayerProjection.delete().where(PlayerProjection.source == "cv").execute()
    _project(STARTER, 31.0, source="espn")

    assert _run().status == ApiStatus.SUCCESS and _rows()[STARTER].raw["prior"] == "espn"


# ---- the chance behind each status (pricing engine step 8b) -------------------------------------------

@pytest.fixture
def status_chances():
    """What the morning's refit stores and the projection reads: nothing yet."""
    db.execute_sql("TRUNCATE nba.status_chances RESTART IDENTITY")
    yield
    db.execute_sql("TRUNCATE nba.status_chances RESTART IDENTITY")


def _graded(monkeypatch, early: float, late: float):
    """The refit's samples: questionable regulars over nine dates, playing `early` of the time on the
    first six and `late` on the last three."""
    from services.facts import status_refit

    dates = [TODAY - timedelta(days=10 - i) for i in range(9)]
    samples = [{"player_id": STARTER, "game_date": day.isoformat(), "status": "questionable",
                "played": k < round(10 * (early if i < 6 else late))}
               for i, day in enumerate(dates) for k in range(10)]
    monkeypatch.setattr(status_refit, "collect_samples", lambda since, until, now: (samples, set(dates)))


def test_the_morning_refits_once_a_day_and_reads_the_table_it_adopted(monkeypatch, status_chances, engine):
    _graded(monkeypatch, 0.6, 0.6)
    PlayerAvailability.create(player=STARTER, game_date=TODAY, verdict="questionable")
    # settled by a box score before today: not standing
    PlayerAvailability.create(player=BENCH, game_date=TODAY - timedelta(days=1), verdict="questionable", final=True)

    assert _run().status == ApiStatus.SUCCESS
    (fitted_id, adopted, dates, since, until, chances, seen), = db.execute_sql(
        "SELECT id, adopted, dates, since, until, chances, samples FROM nba.status_chances WHERE fitted_on = %s",
        (TODAY,)).fetchall()
    assert adopted and chances == {"regular": {"questionable": 0.6}, "other": {}}
    assert (dates, since, until) == (9, TODAY - timedelta(days=10), TODAY - timedelta(days=2))
    # of each status seen, how many had it and how many of them played
    assert seen == {"regular": {"questionable": [90, 54]}, "other": {}}
    # every sample was sent, and nothing but what was seen of him: the engine reads who was a regular
    asked = engine.fits_asked()[0]["samples"]
    assert len(asked) == 90 and asked[0] == {
        "player_id": STARTER, "game_date": (TODAY - timedelta(days=10)).isoformat(), "status": "questionable",
        "played": True}
    # stored before the engine was asked, so it is the table the engine read
    assert _rows()[STARTER].raw["version"] == f"{VERSION}+status-{fitted_id}"

    # a forced rebuild the same day refits nothing more
    assert _run(force=True).status == ApiStatus.SUCCESS
    assert db.execute_sql("SELECT count(*) FROM nba.status_chances").fetchone()[0] == 1


def test_a_refit_that_loses_to_the_hand_set_table_is_stored_and_not_read(monkeypatch, status_chances, engine):
    _graded(monkeypatch, 0.9, 0.1)
    engine.edit = lambda answer: {**answer, "adopted": False} if "adopted" in answer else answer
    PlayerAvailability.create(player=STARTER, game_date=TODAY, verdict="questionable")

    assert _run().status == ApiStatus.SUCCESS
    (adopted,), = db.execute_sql("SELECT adopted FROM nba.status_chances").fetchall()
    assert not adopted
    assert _rows()[STARTER].raw["version"] == f"{VERSION}+status-fixed"


def test_the_page_shows_the_chances_prices_use(monkeypatch, status_chances, engine):
    from services.facts.status_chances import build

    # no fit yet: every chance is the one set by hand
    shown = build()
    assert (shown.fitted_on, shown.passed_over, shown.brier_fitted) == (None, None, None)
    assert [(row.status, row.hand_set, row.regulars.chance, row.others.fitted) for row in shown.statuses] == [
        ("out", 0.0, 0.0, False), ("doubtful", 0.05, 0.05, False), ("questionable", 0.15, 0.15, False),
        ("day_to_day", 0.5, 0.5, False), ("probable", 0.9, 0.9, False)]

    _graded(monkeypatch, 0.6, 0.6)
    assert _run().status == ApiStatus.SUCCESS
    shown = build()
    assert (shown.fitted_on, shown.dates, shown.passed_over) == (TODAY, 9, None)
    assert (shown.since, shown.until) == (TODAY - timedelta(days=10), TODAY - timedelta(days=2))
    assert shown.test_players == 30 and shown.brier_fitted < shown.brier_hand_set
    questionable = next(row for row in shown.statuses if row.status == "questionable")
    # a regular's comes from the fit; nobody else had the status, so theirs is the one set by hand
    assert questionable.regulars.model_dump() == {"chance": 0.6, "fitted": True, "players": 90, "played": 54}
    assert questionable.others.model_dump() == {"chance": 0.15, "fitted": False, "players": 0, "played": 0}

    # a newer fit that did worse is told of, and the one in use stays
    db.execute_sql("INSERT INTO nba.status_chances (fitted_on, read, chances, samples, adopted) "
                   "VALUES (%s, 'morning', '{\"regular\": {\"questionable\": 0.1}}', '{}', false)",
                   (TODAY + timedelta(days=1),))
    later = build()
    assert (later.fitted_on, later.passed_over) == (TODAY, TODAY + timedelta(days=1))
    assert later.statuses == shown.statuses


def test_a_refit_that_fails_leaves_the_table_in_use(monkeypatch, status_chances):
    from services.facts import status_refit

    db.execute_sql(
        "INSERT INTO nba.status_chances (fitted_on, read, chances, samples, adopted) "
        "VALUES (%s, 'morning', '{\"regular\": {\"questionable\": 0.5722}}', '{}', true)", (TODAY - timedelta(days=1),))
    PlayerAvailability.create(player=STARTER, game_date=TODAY, verdict="questionable")

    def broken(*_a, **_k):
        raise RuntimeError("replay failed")

    monkeypatch.setattr(status_refit, "collect_samples", broken)
    assert _run().status == ApiStatus.SUCCESS
    assert db.execute_sql("SELECT count(*) FROM nba.status_chances").fetchone()[0] == 1
    assert _rows()[STARTER].raw["version"].endswith("+status-1")


def test_a_refit_the_engine_cannot_make_leaves_the_table_in_use(monkeypatch, status_chances, engine):
    _graded(monkeypatch, 0.6, 0.6)
    # an answer that is no fit, where the morning's own is as it should be
    engine.edit = lambda answer: {"nothing": True} if "adopted" in answer else answer

    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 7
    assert db.execute_sql("SELECT count(*) FROM nba.status_chances").fetchone()[0] == 0


def test_with_no_status_table_yet_nothing_is_refitted_and_the_day_is_built():
    PlayerAvailability.create(player=STARTER, game_date=TODAY, verdict="questionable")
    with without("nba.status_chances"):
        assert _run().status == ApiStatus.SUCCESS
    assert _rows()[STARTER].raw["version"] == f"{VERSION}+status-fixed"
