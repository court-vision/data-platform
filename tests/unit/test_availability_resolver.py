"""
The availability resolver (pipelines.transformers.availability): pure, so every
rule from the plan's § 2 is a list of reports in, one verdict out.
"""

from datetime import date, datetime, timedelta, timezone

import pytest

from pipelines.transformers.availability import (
    GameContext,
    Report,
    StoredVerdict,
    is_reaction_event,
    names_game_day,
    next_row,
    resolve,
    should_record,
)

pytestmark = pytest.mark.unit

TUESDAY = date(2026, 10, 20)
T0 = datetime(2026, 10, 20, 16, 0, tzinfo=timezone.utc)   # noon ET on the game day
GAME = GameContext(game_date=TUESDAY, game_id="0022600002", day_words=("Knicks", "New York"))


def rep(source, status, minutes=0, **kw):
    at = T0 + timedelta(minutes=minutes)
    return Report(source=source, status=status, observed_at=at, source_time=kw.pop("source_time", at), **kw)


def verdict_of(*reports, game=GAME):
    v = resolve(list(reports), game)
    return v.verdict if v else None


# ---- ranking ----------------------------------------------------------------------


def test_box_score_inactive_is_final_out_and_beats_everything():
    v = resolve([rep("nba_report", "probable"), rep("espn_injuries", "questionable"),
                 rep("nba_boxscore", "inactive", minutes=-30, reason="INACTIVE_INJURY")], GAME)
    assert (v.verdict, v.final, v.decided_by, v.confidence) == ("out", True, "nba_boxscore", 100)


def test_box_score_active_is_final_available_and_overrides_the_espn_floor():
    v = resolve([rep("espn_fantasy", "out"), rep("nba_boxscore", "active")], GAME)
    assert (v.verdict, v.final) == ("available", True)


def test_nba_report_beats_espn_even_when_older():
    assert verdict_of(rep("nba_report", "doubtful", minutes=-120), rep("espn_injuries", "questionable")) == "doubtful"


def test_within_a_source_the_newest_source_time_wins():
    old = rep("nba_report", "questionable", minutes=-60)
    new = rep("nba_report", "out", minutes=-5)
    assert verdict_of(new, old) == "out"


def test_espn_fantasy_maps_through_when_it_is_the_only_source():
    assert verdict_of(rep("espn_fantasy", "doubtful")) == "doubtful"
    assert verdict_of(rep("espn_fantasy", "available")) == "available"


def test_news_claim_is_the_last_resort():
    v = resolve([rep("news_claim", "out", confidence=55)], GAME)
    assert (v.verdict, v.confidence) == ("out", 55)
    assert verdict_of(rep("news_claim", "out"), rep("espn_fantasy", "questionable")) == "questionable"


def test_no_report_with_a_game_is_no_row():
    assert resolve([], GAME) is None


# ---- the ESPN floor (decision 3) -------------------------------------------------------


def test_espn_fantasy_out_is_a_floor_under_a_better_nba_report():
    v = resolve([rep("nba_report", "questionable"), rep("espn_fantasy", "out", reason="OUT")], GAME)
    assert (v.verdict, v.decided_by, v.final) == ("out", "espn_fantasy", False)


def test_the_floor_keeps_the_out_reports_own_source_when_it_already_says_out():
    v = resolve([rep("nba_report", "out"), rep("espn_fantasy", "out")], GAME)
    assert v.decided_by == "nba_report"


# ---- ESPN injuries: Out / Day-To-Day ---------------------------------------------------


def test_espn_out_with_a_later_return_date_is_out():
    assert verdict_of(rep("espn_injuries", "out", expected_return=date(2026, 11, 1))) == "out"


def test_espn_out_with_a_return_date_by_the_game_is_day_to_day():
    assert verdict_of(rep("espn_injuries", "out", expected_return=TUESDAY)) == "day_to_day"


def test_espn_out_with_a_return_date_by_the_game_takes_the_blurbs_status_for_it():
    blurb = "Brunson (ankle) is questionable for Tuesday's game against the Knicks."
    assert verdict_of(rep("espn_injuries", "out", expected_return=TUESDAY, detail=blurb)) == "questionable"


@pytest.mark.parametrize("comment", [
    "Brunson (ankle) won't play Tuesday against the Celtics.",
    "Brunson has been ruled out for Tuesday's game.",
    "Brunson will not play against the Knicks.",
    "Brunson will sit out tonight's game for rest.",
    "Brunson (rest) isn't expected to play in Tuesday's game against the Celtics.",
    "Brunson will be rested for Tuesday's game against the Celtics.",
])
def test_day_to_day_with_a_wont_play_blurb_that_names_the_game_is_out(comment):
    assert verdict_of(rep("espn_injuries", "day_to_day", detail=comment)) == "out"


@pytest.mark.parametrize("comment", [
    "Brunson (ankle) won't play Thursday against the Bulls.",          # a later game
    "Brunson (ankle) is questionable for Thursday's game against the Bulls.",
    "Brunson (knee) did not play in Tuesday's 114-93 loss to the Celtics.",   # a recap, not a ruling
    "Brunson (ankle) hasn't been ruled out for Tuesday's game against the Celtics.",   # a ruling denied
    "Brunson has not been ruled out of Tuesday's game against the Celtics.",
    "Brunson (ankle) could sit out Tuesday's game against the Celtics.",             # only possible
])
def test_day_to_day_otherwise_stays_day_to_day(comment):
    assert verdict_of(rep("espn_injuries", "day_to_day", detail=comment)) == "day_to_day"


@pytest.mark.parametrize("comment, status", [
    ("Brunson is probable for Tuesday's game.", "probable"),
    ("Brunson is listed as questionable against the Knicks.", "questionable"),
    ("Brunson (ankle) is doubtful for Tuesday's game against the Knicks.", "doubtful"),
    ("Brunson (ankle) is considered a game-time decision for Tuesday's matchup.", "questionable"),
    ("Brunson (ankle) has been upgraded to probable for Tuesday's game against New York.", "probable"),
    ("Brunson (ankle) has been downgraded from questionable to doubtful for Tuesday's game.", "doubtful"),
    ("Brunson missed Saturday's game. He's questionable for Tuesday's contest against the Knicks.", "questionable"),
    ("Brunson (ankle) is doubtful for Tuesday's game. He's probable for Thursday's game against the Bulls.",
     "doubtful"),
    ("Brunson is doubtful for Tuesday's game but probable for Thursday's game.", "doubtful"),
    ("Brunson is probable for Thursday's game but doubtful for Tuesday's game against the Knicks.", "doubtful"),
    ("Against the Knicks on Tuesday, Brunson is questionable.", "questionable"),
    ("Brunson (ankle) is listed as questionable. He's been sidelined since Friday's game against the Knicks.",
     "day_to_day"),                                                     # names another day, not this one
    ("Brunson sprained his ankle ahead of Tuesday's game against Boston. He's questionable.", "questionable"),
    ("Brunson was questionable before Saturday's game and played 30 minutes. He'll face the Knicks Tuesday.",
     "day_to_day"),                                                     # a recap
    ("Brunson had been listed as doubtful. He faces the Knicks Tuesday.", "day_to_day"),
    ("Brunson was initially listed as probable for Tuesday's game.", "day_to_day"),        # a recap
    ("Brunson was previously considered doubtful for Tuesday's game.", "day_to_day"),
    ("Brunson has been upgraded to probable for Tuesday's game.", "probable"),
    ("Brunson is doubtful against Boston. He could return Tuesday against the Knicks.", "day_to_day"),
    ("Brunson is doubtful. He could return Tuesday against the Knicks.", "doubtful"),
])
def test_day_to_day_takes_the_status_the_blurb_gives_the_game(comment, status):
    assert verdict_of(rep("espn_injuries", "day_to_day", detail=comment)) == status


def test_each_status_in_a_sentence_speaks_for_the_day_named_after_it():
    blurb = "Brunson is doubtful for Tuesday's game but probable for Thursday's game."
    written = T0 - timedelta(days=1)
    thursday = GameContext(game_date=date(2026, 10, 22), game_id="0022600009", day_words=("Chicago", "Bulls"))
    report = rep("espn_injuries", "day_to_day", detail=blurb, source_time=written)
    assert verdict_of(report) == "doubtful"
    assert verdict_of(report, game=thursday) == "probable"


def test_a_blurbs_status_only_names_the_game_in_the_week_before_it():
    blurb = "Brunson (ankle) is doubtful for Tuesday's game against the Knicks."
    assert verdict_of(rep("espn_injuries", "day_to_day", detail=blurb, source_time=T0 - timedelta(days=8))) == "day_to_day"
    assert verdict_of(rep("espn_injuries", "day_to_day", detail=blurb, source_time=T0 - timedelta(days=2))) == "doubtful"


def test_on_an_off_day_the_blurb_is_read_against_his_next_game():
    """The Caleb Martin read: Thursday, Dallas off, Friday's game the one the blurb is about."""
    thursday, friday = date(2026, 12, 3), date(2026, 12, 4)
    written = datetime(2026, 12, 3, 20, 0, tzinfo=timezone.utc)
    friday_game = GameContext(game_date=friday, game_id="0022600350", day_words=("San Antonio", "Spurs"))
    off_day = GameContext(game_date=thursday, has_game=False, next_game=friday_game)
    doubtful = rep("espn_injuries", "day_to_day", detail="Martin (ankle) is doubtful for Friday's game against the Spurs.",
                   source_time=written, game_id=None)
    v = resolve([doubtful], off_day)
    assert (v.verdict, v.game_id) == ("doubtful", None)
    # without the next game, the off day's own date names nothing
    assert verdict_of(doubtful, game=GameContext(game_date=thursday, has_game=False)) == "day_to_day"


@pytest.mark.parametrize("blurb", [
    "Towns ended with 11 points over 22 minutes in Monday's 122-104 loss to Minnesota. "
    "He won't play Tuesday against Toronto for rest purposes.",
    "Towns played 22 minutes in Monday's loss to Minnesota; he won't play Tuesday against Toronto.",
])
@pytest.mark.parametrize("game_day, expected", [
    (date(2026, 10, 19), "day_to_day"),     # Monday: the recap's game, which he played
    (TUESDAY, "out"),                       # Tuesday: the game the ruling names
])
def test_a_recap_sentence_does_not_name_the_game_the_ruling_is_about(blurb, game_day, expected):
    """Rotowire recaps the game just played, then rules him out of the next one, as
    a new sentence or after a semicolon: only the won't-play clause says which
    game he misses."""
    written = datetime(2026, 10, 20, 2, 47, tzinfo=timezone.utc)   # Monday 10:47 PM ET
    game = GameContext(game_date=game_day, game_id="0022600003", day_words=("Minnesota", "Timberwolves"))
    report = rep("espn_injuries", "day_to_day", detail=blurb, source_time=written)
    assert verdict_of(report, game=game) == expected


def test_a_ruling_sentence_that_names_no_day_leaves_the_whole_blurb_to_name_the_game():
    blurb = "Brunson is dealing with a sprained ankle ahead of Tuesday's game against Boston. He will not play."
    assert verdict_of(rep("espn_injuries", "day_to_day", detail=blurb)) == "out"


def test_tonight_names_the_game_only_when_written_on_the_game_day():
    game = GameContext(game_date=TUESDAY)
    sunday = datetime(2026, 10, 18, 22, 0, tzinfo=timezone.utc)
    assert names_game_day("will sit out tonight", T0, game)
    assert not names_game_day("will sit out tonight", sunday, game)
    # 11 PM ET Monday is 03:00Z Tuesday: the ET date decides, not the UTC one.
    late_monday = datetime(2026, 10, 21, 3, 0, tzinfo=timezone.utc) - timedelta(days=1)
    assert not names_game_day("will sit out tonight", late_monday, game)


def test_a_weekday_names_the_game_only_in_a_blurb_from_the_week_before():
    blurb = "Brunson won't play Tuesday against the Celtics."
    eight_days_before = T0 - timedelta(days=8)
    assert verdict_of(rep("espn_injuries", "day_to_day", detail=blurb, source_time=eight_days_before)) == "day_to_day"
    six_days_before = T0 - timedelta(days=6)
    assert verdict_of(rep("espn_injuries", "day_to_day", detail=blurb, source_time=six_days_before)) == "out"


# ---- no game: roster-level status -------------------------------------------------------


def test_no_game_keeps_the_roster_level_status_without_a_game_id():
    off_day = GameContext(game_date=date(2026, 10, 22), has_game=False)
    v = resolve([rep("espn_injuries", "out", game_id=None, expected_return=date(2026, 11, 1))], off_day)
    assert (v.verdict, v.game_id) == ("out", None)


# ---- report log idempotency ---------------------------------------------------------------


def test_should_record_only_when_the_source_says_something_new():
    first = rep("espn_injuries", "day_to_day", reason="Ankle", detail="Brunson is questionable for Tuesday.")
    assert should_record(None, first)
    # The same word re-observed two minutes later, even with a fresher timestamp: nothing to log.
    assert not should_record(first, rep("espn_injuries", "day_to_day", minutes=2, reason="Ankle",
                                        detail="Brunson is questionable for Tuesday."))
    assert should_record(first, rep("espn_injuries", "out", minutes=2, reason="Ankle",
                                    detail="Brunson is questionable for Tuesday."))
    assert should_record(first, rep("espn_injuries", "day_to_day", minutes=2, reason="Knee",
                                    detail="Brunson is questionable for Tuesday."))


def test_a_moved_return_date_is_logged_so_the_verdict_follows_it():
    """ESPN Out with a return date on the game day resolves to day_to_day, so a
    return date that moves onto the game is news even under the same note."""
    first = rep("espn_injuries", "out", reason="Ankle", detail="Brunson (ankle) is out.",
                expected_return=date(2026, 10, 22))
    moved = rep("espn_injuries", "out", minutes=10, reason="Ankle", detail="Brunson (ankle) is out.",
                expected_return=TUESDAY)
    assert should_record(first, moved)
    assert not should_record(first, rep("espn_injuries", "out", minutes=10, reason="Ankle",
                                        detail="Brunson (ankle) is out.", expected_return=date(2026, 10, 22)))
    assert verdict_of(first) == "out" and verdict_of(moved) == "day_to_day"


def test_a_new_note_under_the_same_status_is_logged_so_its_ruling_counts():
    first = rep("espn_injuries", "day_to_day", reason="Ankle", detail="Brunson is questionable for Tuesday.")
    ruled = rep("espn_injuries", "day_to_day", minutes=90, reason="Ankle", detail="Brunson won't play Tuesday.")
    assert should_record(first, ruled)
    assert verdict_of(first) == "questionable" and verdict_of(first, ruled) == "out"


# ---- verdict row and events -----------------------------------------------------------------


def test_first_row_takes_the_previous_games_verdict_and_counts_as_a_change():
    v = resolve([rep("nba_report", "doubtful")], GAME)
    row, changed = next_row(None, v, T0, verdict_at_previous_game="out")
    assert changed and row["previous_verdict"] == "out" and row["changed_at"] == T0


def test_a_first_row_that_repeats_the_previous_games_verdict_is_not_news():
    # Out all week: the 6 AM rollover writes a new row, not a new scratch.
    week_ago = T0 - timedelta(days=7)
    v = resolve([rep("espn_injuries", "out", expected_return=date(2026, 11, 1))], GAME)
    row, changed = next_row(None, v, T0, verdict_at_previous_game="out", previous_game_changed_at=week_ago)
    assert not changed and row["changed_at"] == week_ago and row["previous_verdict"] == "out"


def test_a_first_row_without_a_previous_verdict_is_measured_against_available():
    out = resolve([rep("espn_injuries", "out", expected_return=date(2026, 11, 1))], GAME)
    row, changed = next_row(None, out, T0)
    assert changed and row["previous_verdict"] is None and row["changed_at"] == T0
    healthy = resolve([rep("nba_boxscore", "active")], GAME)
    row, changed = next_row(None, healthy, T0, verdict_at_previous_game="available")
    assert not changed and row["changed_at"] == T0


def test_a_verdict_change_moves_changed_at_and_previous_verdict():
    current = StoredVerdict(verdict="questionable", previous_verdict=None, changed_at=T0)
    later = T0 + timedelta(minutes=30)
    row, changed = next_row(current, resolve([rep("nba_report", "out")], GAME), later)
    assert changed and row["previous_verdict"] == "questionable" and row["changed_at"] == later


def test_same_verdict_with_new_detail_is_an_update_not_a_change():
    current = StoredVerdict(verdict="out", previous_verdict="questionable", changed_at=T0)
    later = T0 + timedelta(minutes=30)
    row, changed = next_row(current, resolve([rep("nba_report", "out", detail="Left Knee; Sprain")], GAME), later)
    assert not changed
    assert (row["previous_verdict"], row["changed_at"], row["updated_at"]) == ("questionable", T0, later)
    assert row["detail"] == "Left Knee; Sprain"


@pytest.mark.parametrize("verdict,expected", [
    ("out", True), ("doubtful", True), ("available", True),
    ("questionable", False), ("probable", False), ("unknown", False),
])
def test_reaction_events(verdict, expected):
    assert is_reaction_event(True, verdict) is expected
    assert is_reaction_event(False, verdict) is False
