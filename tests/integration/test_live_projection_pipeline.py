"""
The live-projection pipeline against Postgres: what a morning reads (box
scores, the schedule, the preseason projection, where players are, what is
known about an absence), what it stores under source `cv_live`, when it waits
for last night, and what a later tick or a forced run does to a stored day.

The morning is Nov 9, 2025. DEN and BOS have met four times, two days apart,
the last on the 7th, and meet six more times from the 9th.

The season's notes (the Live rankings plan, step 3) are read the same morning:
the last tests here are a note's return date against the feed's, minutes that
hold until a teammate is back, and the notes that are no longer applied.

The rows are the pricing engine's since step 6a of "Facts in Python, processing
in Rust". Here the engine is the stand-in of tests/engine_standin.py: the Python
live model on this database, answering in the engine's shape. So these tests
hold what this platform reads, when it asks, what it asks for and how it stores
the answer; the engine's own arithmetic is tested in the features repository.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

import pytest
import pytz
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
from fits.live_projection_model import expand
from fits.live_projection_rows import load_coefficients
from pipelines import live_projection
from pipelines.live_projection import BOX_SCORES_PIPELINE, SOURCE, LiveProjectionPipeline, stored_on
from schemas.common import ApiStatus
from services.live_notes import ENDED, IN_FORCE, REVIEW_DUE
from services.live_projection_inputs import DEFAULT_TIP, EASTERN, load_inputs, tips_of, tips_through
from services.live_projection_shapes import LINE_KEYS, Availability
from services.projection_shapes import season_label, season_start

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
MODELS = [PlayerProfile, PlayerHistory, PlayerProjection]


@pytest.fixture(scope="module", autouse=True)
def projection_tables(integration_db, adjustments_table):
    db.create_tables(MODELS, safe=True)
    yield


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
def morning(projection_tables, clean_integration_tables, monkeypatch, engine):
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
    ProjectionAdjustment.record(GONE, SEASON, kind="injury", games=0, note="Achilles", author="test")
    _clock(monkeypatch, 6)
    load_coefficients.cache_clear()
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


def test_the_inputs_are_one_morning_as_the_database_has_it():
    inputs = load_inputs(SEASON, TODAY)

    assert len(inputs.lines) == 18 and inputs.newest_line == LAST_NIGHT
    assert {l.team for l in inputs.lines} == {"DEN", "BOS"} and inputs.lines[0].game_id.startswith("002")
    assert inputs.ahead == {"DEN": AHEAD, "BOS": AHEAD}
    assert (inputs.prior_source, inputs.prior_as_of) == ("cv", PRESEASON)
    assert set(inputs.priors) == {STAR, STARTER, BENCH, WAITING, GONE, CELTIC}
    assert inputs.priors[STAR].minutes == 34.0 and inputs.priors[STAR].per_game["reb"] == pytest.approx(6.8)
    assert inputs.teams[WAITING] == "DEN" and inputs.teams[GONE] == "BOS"
    # Last season's age plus a year
    assert inputs.ages[BENCH] == pytest.approx(21.4)
    star, gone = inputs.known[STAR], inputs.known[GONE]
    assert (star.out_next, star.return_date, star.out_for_season) == (True, AHEAD[2], False)
    assert (gone.out_next, gone.return_date, gone.out_for_season) == (False, None, True)
    assert set(inputs.known) == {STAR, GONE}


def test_a_morning_stores_a_line_per_game_left_for_everyone():
    result = _run()

    assert result.status == ApiStatus.SUCCESS and result.records_processed == 7
    rows = _rows()
    assert set(rows) == {STAR, STARTER, BENCH, WAITING, GONE, CELTIC, UNPROJECTED}
    assert stored_on(SEASON, TODAY) == 7

    star = rows[STAR]
    assert star.season == SEASON and star.pipeline_run_id is not None
    assert star.raw["team"] == "DEN" and star.raw["prior"] == "cv"
    assert star.raw["version"] == f"{load_coefficients().version}+status-fixed"
    assert set(star.raw["rates"]) == set(LINE_KEYS)
    # Out until the return date the feed gives: nothing in the first two games, then his share
    games = expand(star.raw["timeline"], AHEAD)
    assert [g.chance for g in games[:2]] == [0.0, 0.0] and all(0.5 < g.chance < 1.0 for g in games[2:])
    assert star.raw["games"] == pytest.approx(sum(g.chance for g in games), abs=0.05)
    assert star.projected_gp == round(star.raw["games"]) and 2 <= star.projected_gp <= 4
    assert star.raw["parts"]["known"] == {"out_next": True, "out_for_season": False,
                                          "return_date": AHEAD[2].isoformat()}
    # Short of his usual minutes in the first game back, and about at them by the last
    assert games[2].minutes < games[3].minutes < games[-1].minutes == pytest.approx(34.0, abs=1.0)
    assert games[2].minutes < float(star.min) < 34.0 and float(star.pts) > 15

    # The fill-in plays more while the star is out than after he is back
    bench = expand(rows[BENCH].raw["timeline"], AHEAD)
    assert bench[0].minutes > bench[-1].minutes and float(rows[BENCH].min) > 12
    # The season written off: no games, and still the line he would play
    assert rows[GONE].projected_gp == 0 and rows[GONE].raw["games"] == 0.0 and float(rows[GONE].min) == 30.0
    # Not yet played: on his team's schedule along the curve of players who have not debuted
    assert rows[WAITING].raw["parts"]["not_yet_played"] is True and 0 < rows[WAITING].raw["games"] < 3
    # Nothing projects him: this season's games against the pool's line
    assert rows[UNPROJECTED].raw["parts"]["prior_minutes"] is None
    assert float(rows[UNPROJECTED].min) == pytest.approx(18.0, abs=0.5)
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
    read = live_projection.load_inputs

    def read_while_the_batch_runs(season, day):
        inputs = read(season, day)
        now = datetime.utcnow()
        PipelineRun.create(pipeline_name=BOX_SCORES_PIPELINE, started_at=now, completed_at=now, status="success")
        return inputs

    monkeypatch.setattr(live_projection, "load_inputs", read_while_the_batch_runs)
    waiting = _run()
    assert waiting.status == ApiStatus.ERROR and "was writing while" in (waiting.error or "")
    assert stored_on(SEASON, TODAY) == 0

    # The next tick reads with nothing writing under it
    monkeypatch.setattr(live_projection, "load_inputs", read)
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 7


# ---- the engine builds it (step 6a) ---------------------------------------------------------------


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
    assert stored_on(SEASON, TODAY) == 0             # no Python build stands in for it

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


def test_with_no_game_played_or_none_left_there_is_nothing_to_project():
    PlayerGameStats.delete().execute()
    assert _run().status == ApiStatus.SUCCESS and stored_on(SEASON, TODAY) == 0


def test_espns_projection_is_the_prior_where_court_vision_has_none():
    PlayerProjection.delete().where(PlayerProjection.source == "cv").execute()
    _project(STARTER, 31.0, source="espn")

    inputs = load_inputs(SEASON, TODAY)
    assert inputs.prior_source == "espn" and set(inputs.priors) == {STARTER}
    assert _run().status == ApiStatus.SUCCESS and _rows()[STARTER].raw["prior"] == "espn"


def test_a_verdict_that_is_old_or_not_out_says_nothing_about_today():
    PlayerAvailability.delete().execute()
    PlayerAvailability.create(player=STAR, game_date=TODAY - timedelta(days=3), verdict="out", expected_return=AHEAD[3])
    PlayerAvailability.create(player=STARTER, game_date=TODAY - timedelta(days=1), verdict="out")
    PlayerAvailability.create(player=STARTER, game_date=TODAY, verdict="active")
    PlayerAvailability.create(player=BENCH, game_date=TODAY - timedelta(days=1), verdict="out",
                              expected_return=TODAY - timedelta(days=1))

    known = load_inputs(SEASON, TODAY).known
    # The star's verdict is three days old; the starter's newest says he plays
    assert STAR not in known and STARTER not in known
    # Out as of yesterday, with a return date that has already passed: out of the next game, no date
    assert (known[BENCH].out_next, known[BENCH].return_date) == (True, None)


def test_once_the_days_game_is_over_its_teams_read_tomorrows_verdicts():
    # The report has already written tomorrow's: the star cleared, the starter ruled out
    tomorrow = TODAY + timedelta(days=1)
    PlayerAvailability.create(player=STAR, game_date=tomorrow, verdict="available")
    PlayerAvailability.create(player=STARTER, game_date=tomorrow, verdict="out", expected_return=AHEAD[2])

    # Before the final, today's verdicts are the ones read: the star sits tonight
    known = load_inputs(SEASON, TODAY).known
    assert known[STAR].out_next and STARTER not in known

    # The game is over and its lines are in, so both teams read what tomorrow will read
    for pid, team, minutes in ((STARTER, "DEN", 30), (BENCH, "DEN", 30), (CELTIC, "BOS", 32)):
        _box(pid, team, len(PLAYED), TODAY, minutes)
    known = load_inputs(SEASON, TODAY).known
    assert STAR not in known
    assert (known[STARTER].out_next, known[STARTER].return_date) == (True, AHEAD[2])


# ---- the season's notes ------------------------------------------------------------------


def _note(pid: int, *, written: datetime, **fields) -> ProjectionAdjustment:
    """A season note saved at `written`, Eastern. The table keeps UTC."""
    base = dict(scope="season", kind="injury_current", note="read off a report", author="test",
                review_date=TODAY + timedelta(days=14))
    record = ProjectionAdjustment.record(pid, SEASON, **(base | fields))
    saved = EASTERN.localize(written).astimezone(pytz.utc).replace(tzinfo=None)
    ProjectionAdjustment.update(created_at=saved).where(ProjectionAdjustment.id == record.id).execute()
    return record


THIS_MORNING = datetime.combine(TODAY, time(5, 0))


def test_a_notes_return_date_is_believed_over_the_feeds():
    # The feed has the star back for the third game from here; the note read the report as the fifth
    note = _note(STAR, written=THIS_MORNING, return_date=AHEAD[4], return_earliest=AHEAD[3],
                 return_latest=AHEAD[5], confidence="likely")

    inputs = load_inputs(SEASON, TODAY)
    assert inputs.known_before_notes[STAR].return_date == AHEAD[2]
    assert inputs.known[STAR] == Availability(out_next=True, return_date=AHEAD[4], out_now=True)
    assert inputs.standings[STAR].state == IN_FORCE and inputs.role_notes == {}

    assert _run().status == ApiStatus.SUCCESS
    star = _rows()[STAR]
    games = expand(star.raw["timeline"], AHEAD)
    assert [g.chance for g in games[:4]] == [0.0] * 4 and all(0.5 < g.chance < 1.0 for g in games[4:])
    assert star.raw["parts"]["known"] == {"out_next": True, "out_for_season": False,
                                          "return_date": AHEAD[4].isoformat(), "note": note.id}
    # The note took games, and the longer absence more of the first ones back
    assert games[4].minutes < 30.0 and games[4].minutes < games[5].minutes < 34.0
    # The preseason adjustment that writes a season off is another scope, and still read
    assert _rows()[GONE].projected_gp == 0 and "note" not in _rows()[GONE].raw["parts"]["known"]


def test_a_note_can_say_he_is_out_when_no_box_score_or_feed_does():
    # The starter played last night and nothing has ruled him out: only the note knows
    _note(STARTER, written=datetime.combine(LAST_NIGHT, time(23, 30)), games=0, kind="injury_current")

    assert _run().status == ApiStatus.SUCCESS
    starter = _rows()[STARTER]
    assert (starter.projected_gp, starter.raw["games"]) == (0, 0.0)
    assert starter.raw["parts"]["known"]["out_for_season"] is True
    # He keeps the line he would play
    assert float(starter.min) == pytest.approx(30.0, abs=1.5)


def test_minutes_on_a_note_hold_until_the_teammate_it_depends_on_is_back():
    note = _note(BENCH, written=THIS_MORNING, kind="role", minutes=30, usage=1.15, depends_on_player=STAR)

    inputs = load_inputs(SEASON, TODAY)
    assert inputs.role_notes[BENCH].minutes == 30.0 and inputs.role_notes[BENCH].depends_on == STAR
    assert BENCH not in inputs.known                      # a role note says nothing about his own games

    assert _run().status == ApiStatus.SUCCESS
    bench = _rows()[BENCH]
    games = expand(bench.raw["timeline"], AHEAD)
    # The two games the star is sure to miss are the note's, exactly; from his return they slide to the model's
    assert [(g.minutes, g.usage) for g in games[:2]] == [(30.0, 1.15)] * 2
    assert games[2].minutes < 30.0 and games[-1].minutes < games[2].minutes
    stored = bench.raw["parts"]["note"]
    assert (stored["id"], stored["minutes"], stored["usage"], stored["depends_on"]) == (note.id, 30.0, 1.15, STAR)
    assert stored["through"] == AHEAD[1].isoformat()
    assert "known" not in bench.raw["parts"]


def test_a_note_past_its_review_date_or_spent_by_a_game_is_not_applied():
    # Nobody has read the starter's note again since its review date
    _note(STARTER, written=datetime.combine(PLAYED[0], time(9, 0)), return_date=AHEAD[3], minutes=20,
          review_date=TODAY - timedelta(days=1))
    # The Celtic's said out for the season, and he has played three games since it was written
    _note(CELTIC, written=datetime.combine(PLAYED[1], time(9, 0)), games=0)
    # The bench player's minutes ran through the last game played
    _note(BENCH, written=datetime.combine(PLAYED[2], time(9, 0)), kind="role", minutes=30, until_date=LAST_NIGHT)

    inputs = load_inputs(SEASON, TODAY)
    assert {pid: s.state for pid, s in inputs.standings.items()} == {
        STARTER: REVIEW_DUE, CELTIC: ENDED, BENCH: ENDED}
    assert "read again since" in inputs.standings[STARTER].reasons[0]
    assert f"he played on {LAST_NIGHT.isoformat()}" in inputs.standings[CELTIC].reasons[0]
    assert set(inputs.notes) == {STARTER, CELTIC, BENCH} and inputs.role_notes == {}
    assert inputs.known == inputs.known_before_notes

    with_notes = {pid: (r.projected_gp, r.raw["timeline"]) for pid, r in (_run() and _rows()).items()}
    ProjectionAdjustment.delete().where(ProjectionAdjustment.scope == "season").execute()
    _run(force=True)
    assert {pid: (r.projected_gp, r.raw["timeline"]) for pid, r in _rows().items()} == with_notes


def test_a_note_is_spent_only_by_a_game_that_tipped_after_it_was_written():
    Game.update(start_time_et=time(22, 0)).where(Game.game_date == LAST_NIGHT).execute()

    # Written at nine with him out, and he played the late game after all
    _note(CELTIC, written=datetime.combine(LAST_NIGHT, time(21, 0)), return_date=AHEAD[3])
    inputs = load_inputs(SEASON, TODAY)
    assert inputs.last_played[CELTIC] == datetime.combine(LAST_NIGHT, time(22, 0))
    assert (inputs.standings[CELTIC].state, CELTIC in inputs.known) == (ENDED, False)

    # Read again after the game he was hurt in: that game is not one he came back for
    _note(CELTIC, written=datetime.combine(LAST_NIGHT, time(23, 45)), return_date=AHEAD[3])
    inputs = load_inputs(SEASON, TODAY)
    assert inputs.standings[CELTIC].games is True
    assert inputs.known[CELTIC] == Availability(return_date=AHEAD[3], out_now=True)

    # The editor reads the same tips for a few players without the season's box scores:
    # a game with no start time on the schedule is taken to have tipped at seven
    assert tips_of([CELTIC, STAR, WAITING], SEASON, TODAY) == {
        CELTIC: datetime.combine(LAST_NIGHT, time(22, 0)), STAR: datetime.combine(PLAYED[1], DEFAULT_TIP)}
    assert {pid: inputs.last_played[pid] for pid in (CELTIC, STAR)} == tips_of([CELTIC, STAR], SEASON, TODAY)

    # Once today's game is over and its lines are in, the model and the editor both read it
    _box(CELTIC, "BOS", len(PLAYED), TODAY, 30)
    inputs = load_inputs(SEASON, TODAY)
    assert inputs.last_played[CELTIC] == datetime.combine(TODAY, DEFAULT_TIP)
    assert tips_through([CELTIC], SEASON, TODAY) == {CELTIC: inputs.last_played[CELTIC]}


# ---- the chance behind each status (pricing engine step 8b) -------------------------------------------

# backend migration 0068: the table the morning's refit stores and the projection reads
STATUS_CHANCES_DDL = """
    CREATE TABLE IF NOT EXISTS nba.status_chances (
        id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
        fitted_at timestamp with time zone NOT NULL DEFAULT now(),
        fitted_on date NOT NULL, since date, until date, dates integer NOT NULL DEFAULT 0,
        read varchar(12) NOT NULL, chances jsonb NOT NULL, samples jsonb NOT NULL,
        test_players integer NOT NULL DEFAULT 0, brier_fixed double precision, brier_fitted double precision,
        adopted boolean NOT NULL DEFAULT false, pipeline_run_id uuid
    )
"""


@pytest.fixture
def status_chances():
    db.execute_sql(STATUS_CHANCES_DDL)
    db.execute_sql("TRUNCATE nba.status_chances RESTART IDENTITY")
    yield
    db.execute_sql("DROP TABLE nba.status_chances")


def _graded(monkeypatch, early: float, late: float):
    """The refit's samples: questionable regulars over nine dates, playing `early` of the time on the
    first six and `late` on the last three."""
    from services import status_refit
    from services.status_chances import Sample

    dates = [TODAY - timedelta(days=10 - i) for i in range(9)]
    samples = [Sample(day, "questionable", k < round(10 * (early if i < 6 else late)), True)
               for i, day in enumerate(dates) for k in range(10)]
    monkeypatch.setattr(status_refit, "collect_samples",
                        lambda since, until, now, reads: ({"morning": samples}, set(dates)))


def _starter_tonight() -> float:
    return expand(_rows()[STARTER].raw["timeline"], AHEAD)[0].chance


def test_the_morning_refits_once_a_day_and_reads_the_table_it_adopted(monkeypatch, status_chances):
    _graded(monkeypatch, 0.6, 0.6)
    PlayerAvailability.create(player=STARTER, game_date=TODAY, verdict="questionable")
    # settled by a box score before today: not standing
    PlayerAvailability.create(player=BENCH, game_date=TODAY - timedelta(days=1), verdict="questionable", final=True)

    assert _run().status == ApiStatus.SUCCESS
    (fitted_id, adopted, dates, chances), = db.execute_sql(
        "SELECT id, adopted, dates, chances FROM nba.status_chances WHERE fitted_on = %s", (TODAY,)).fetchall()
    assert adopted and dates == 9 and chances == {"regular": {"questionable": 0.6}, "other": {}}
    rows = _rows()
    assert rows[STARTER].raw["version"] == f"{load_coefficients().version}+status-{fitted_id}"
    assert _starter_tonight() == pytest.approx(0.6, abs=0.001)
    inputs = load_inputs(SEASON, TODAY)
    assert inputs.status_table == fitted_id and set(inputs.statuses) == {STARTER}

    # a forced rebuild the same day refits nothing more
    assert _run(force=True).status == ApiStatus.SUCCESS
    assert db.execute_sql("SELECT count(*) FROM nba.status_chances").fetchone()[0] == 1


def test_a_refit_that_loses_to_the_hand_set_table_is_stored_and_not_read(monkeypatch, status_chances):
    _graded(monkeypatch, 0.9, 0.1)
    PlayerAvailability.create(player=STARTER, game_date=TODAY, verdict="questionable")

    assert _run().status == ApiStatus.SUCCESS
    (adopted,), = db.execute_sql("SELECT adopted FROM nba.status_chances").fetchall()
    assert not adopted
    # the hand-set chance, with no table adopted
    assert _rows()[STARTER].raw["version"] == f"{load_coefficients().version}+status-fixed"
    assert _starter_tonight() == pytest.approx(0.15, abs=0.001)


def test_a_refit_that_fails_leaves_the_table_in_use(monkeypatch, status_chances):
    from services import status_refit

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
    assert _starter_tonight() == pytest.approx(0.5722, abs=0.001)     # the timeline keeps 3 places


def test_with_no_status_table_yet_nothing_is_refitted_and_the_hand_set_chances_are_read():
    db.execute_sql("DROP TABLE IF EXISTS nba.status_chances")
    PlayerAvailability.create(player=STARTER, game_date=TODAY, verdict="questionable")
    assert _run().status == ApiStatus.SUCCESS
    assert _rows()[STARTER].raw["version"] == f"{load_coefficients().version}+status-fixed"
    inputs = load_inputs(SEASON, TODAY)
    assert inputs.status_table is None and inputs.statuses == {STARTER: ((TODAY, 0.15),)}
