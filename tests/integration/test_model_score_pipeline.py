"""
The model-score pipeline against Postgres: which stored rows and box scores a
night is scored from, what is stored, and what a later run does. The engine is
a stand-in that notes what it was asked and counts it (its arithmetic is tested
in the features repository); the season is made up.

Today is Dec 22. SAS and DEN met on the 1st, 8th, 15th and 21st, and a live
projection was stored on each of those mornings.
"""

from __future__ import annotations

from datetime import date, datetime

import pytest

from core.settings import settings
from db.base import db
from cv_core.db.models.nba import PlayerHistory, PlayerProfile, PlayerProjection
from db.models.nba import ModelScore, NightLine, NightPrice
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.player_game_stats import PlayerGameStats
from cv_core.db.models.nba.players import Player
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines import model_score
from pipelines.model_score import ModelScorePipeline
from schemas.common import ApiStatus
from services import model_lines, model_scores
from services.engine_client import FIGURES
from services.features_client import NoAnswer
from services.live_projection_inputs import LIVE_STATS_PIPELINE
from services.live_projection_shapes import LINE_KEYS
from services.projection_shapes import season_label, season_start
from tests.features_fakes import StandIn

pytestmark = pytest.mark.integration

SEASON = settings.nba_season
YEAR = season_start(SEASON)
TODAY = date(YEAR, 12, 22)
NIGHTS = [date(YEAR, 12, day) for day in (1, 8, 15, 21)]
WEMBY, CASTLE, JOKIC, MOVED = 1641705, 1642264, 203999, 7
LINE = dict.fromkeys(LINE_KEYS, 1.0)
STEPS = ["usual", "recent", "opponent"]


@pytest.fixture(scope="module", autouse=True)
def tables(integration_db):
    db.create_tables([PlayerProfile, PlayerHistory, PlayerProjection, ModelScore, NightLine, NightPrice], safe=True)
    yield
    db.drop_tables([ModelScore, NightLine, NightPrice])


def _game_id(n: int) -> str:
    return f"002{YEAR % 100:02d}{n:05d}"


def _box(pid: int, team: str, n: int, pts: int = 24, run: PipelineRun | None = None) -> None:
    stats = dict.fromkeys(LINE_KEYS, 1) | {"pts": pts}
    PlayerGameStats.create(player=pid, team=team, game=_game_id(n), game_date=NIGHTS[n], min=30, fpts=0,
                           pipeline_run_id=run.id if run else None, **stats)


def _row(pid: int, team: str, day: date) -> None:
    PlayerProjection.create(
        player=pid, season=SEASON, source="cv_live", as_of_date=day, projected_gp=50, min=31.5, **LINE,
        raw={"version": "v1", "games": 50.2, "team": team, "rates": LINE, "timeline": [[day.isoformat(), day.isoformat(),
             1, 0.9, 31.5, 1.0]], "prior": "cv", "parts": {"games_played": 12, "streak": 0, "slope": 0.03}},
    )


class Engine(StandIn):
    """Answers with counts of what it was sent."""

    def __init__(self):
        super().__init__()
        self.fails_on = None
        self.no_steps_on: set[date] = set()

    def answer(self, route, body):
        if date.fromisoformat(body["game_date"]) == self.fails_on:
            self.asked.pop()
            raise NoAnswer("features_timeout")
        players = body["players"]
        played = [p for p in players if p["had"]]
        miss = {"n": len(played), "said": 25.0 * len(played), "had": 24.0 * len(played), "off": 9.0 * len(played),
                "squared": 150.0 * len(played)}
        whole = {p["player_id"]: [25.0, 31.5, *[1.0] * 12] for p in players}
        steps = "steps" in body and date.fromisoformat(body["game_date"]) not in self.no_steps_on
        after = [[v - (len(STEPS) - 1 - k) for v in whole[WEMBY]] for k in range(len(STEPS))]
        odds = {"n": len(players), "said": 0.9 * len(players), "played": len(played), "squared": 0.0}
        return {
            "as_of": body["as_of"], "game_date": body["game_date"], "versions": ["v1"], "players": len(players),
            "played": len(played),
            "score": {"points": miss, "minutes": miss, "points_at_his_minutes": miss, "stats": dict.fromkeys(LINE_KEYS, miss),
                      "against_average": {}, "chance": odds, "chance_bins": [], "groups": []},
            "nights": [{"player_id": p["player_id"], "chance": 0.9, "minutes": 31.5, "points": 25.0,
                        "had_minutes": p["had"] and p["had"]["min"], "had_points": p["had"] and p["had"]["pts"],
                        "line": whole[p["player_id"]],
                        "had": p["had"] and [p["had"]["pts"], p["had"]["min"], *(p["had"][key] for key in LINE_KEYS)],
                        "steps": after if steps and p["player_id"] != JOKIC else None}
                       for p in players],
            "figures": list(FIGURES), "no_steps": None if steps or "steps" not in body else "the reads failed",
            "steps": {"steps": STEPS, "said": [[v * len(played) for v in line] for line in after],
                      "squared": after} if steps else None,
        }

    def questions(self) -> list[tuple[date, date, dict[int, dict]]]:
        """Each question asked: the morning, the night, and the players sent by id."""
        return [(date.fromisoformat(body["as_of"]), date.fromisoformat(body["game_date"]),
                 {p["player_id"]: p for p in body["players"]}) for _path, body in self.asked]

    def nights(self):
        return [(game_date, (game_date - as_of).days) for as_of, game_date, _players in self.questions()]


@pytest.fixture(autouse=True)
def engine(clean_integration_tables, monkeypatch):
    db.execute_sql("TRUNCATE nba.player_projections, nba.player_history, nba.player_profiles, nba.model_scores, "
                   "nba.night_lines "
                   "RESTART IDENTITY CASCADE")
    for pid, name in ((WEMBY, "Victor Wembanyama"), (CASTLE, "Stephon Castle"), (JOKIC, "Nikola Jokic"), (MOVED, "Moved")):
        Player.create(id=pid, name=name, name_normalized=name.lower())
    PlayerHistory.create(player_id=WEMBY, season=season_label(YEAR - 1), player_name="Victor Wembanyama", team="SAS",
                         age=21.9, from_year=2023, gp=60, min=1900)
    for n, day in enumerate(NIGHTS):
        Game.create(game_id=_game_id(n), game_date=day, season=SEASON, home_team="SAS", away_team="DEN", status="final")
        _box(WEMBY, "SAS", n, pts=20 + n)
        _box(JOKIC, "DEN", n)
        for pid, team in ((WEMBY, "SAS"), (CASTLE, "SAS"), (JOKIC, "DEN")):
            _row(pid, team, day)
        _row(MOVED, "SAS" if n == 0 else "LAL", day)        # traded after the 1st, to a team with no game
    stand_in = Engine()
    monkeypatch.setattr(model_score, "engine_client_from_settings", lambda: stand_in)
    monkeypatch.setattr(model_score, "today_et", lambda now=None: TODAY)
    return stand_in


def _run(**options):
    return ModelScorePipeline()._run_sync(options=options or None)


def test_the_first_run_scores_every_night_since_the_first_stored_morning(engine):
    result = _run()
    assert result.status == ApiStatus.SUCCESS and result.records_processed == 6
    assert engine.nights() == [(NIGHTS[0], 0), (NIGHTS[1], 7), (NIGHTS[1], 0), (NIGHTS[2], 7), (NIGHTS[2], 0),
                               (NIGHTS[3], 0)]
    stored = {(row.game_date, row.days_ahead): row for row in ModelScore.select()}
    assert len(stored) == 6
    own = stored[NIGHTS[1], 0]
    assert (own.season, own.version, own.players, own.played) == (SEASON, "v1", 3, 2)
    assert own.score["points"]["n"] == 2 and own.pipeline_run_id is not None
    assert [(p["player_id"], p["team"], p["had_points"]) for p in own.nights] == [
        (JOKIC, "DEN", 24.0), (WEMBY, "SAS", 21.0), (CASTLE, "SAS", None)]
    assert set(own.nights[0]) == {"player_id", "team", "chance", "minutes", "points", "had_minutes", "had_points"}
    assert stored[NIGHTS[1], 7].nights is None and stored[NIGHTS[1], 7].steps is None
    assert own.steps["steps"] == STEPS


def test_every_line_of_a_nights_own_morning_is_kept_whole(engine):
    _run()
    assert {"steps" in body for _path, body in engine.asked if body["as_of"] != body["game_date"]} == {False}
    assert {row.game_date for row in NightLine.select()} == set(NIGHTS)
    wemby, castle, jokic = (NightLine.get(game_date=NIGHTS[1], player_id=pid) for pid in (WEMBY, CASTLE, JOKIC))
    assert (wemby.season, wemby.team) == (SEASON, "SAS") and wemby.chance == pytest.approx(0.9)
    assert wemby.projected == [25.0, 31.5, *[1.0] * 12] and wemby.actual[:3] == [21.0, 30.0, 21.0]
    assert len(wemby.steps) == 3 and wemby.steps[0][:2] == [23.0, 29.5]
    assert castle.actual is None and castle.steps is not None and jokic.steps is None

    # the NBA corrects a box score: his line of the night is replaced, and nobody's is there twice
    count = NightLine.select().count()
    PlayerGameStats.update(pts=40).where((PlayerGameStats.player == WEMBY) & (PlayerGameStats.game == _game_id(3))).execute()
    _run()
    assert NightLine.get(game_date=NIGHTS[3], player_id=WEMBY).actual[0] == 40.0
    assert NightLine.select().count() == count


def test_nights_scored_without_their_steps_are_filled_in_but_for_one_the_engine_cannot_tell(engine, monkeypatch):
    told = []
    monkeypatch.setattr(ModelScorePipeline, "_tell", staticmethod(lambda ctx, season, first: told.append(first)))
    _run()
    ModelScore.update(steps=None).execute()                 # as before there were any
    NightLine.delete().execute()
    engine.asked.clear()
    engine.no_steps_on = {NIGHTS[1]}
    assert _run().status == ApiStatus.SUCCESS
    # the last few nights again as ever, then those without them, and one it can't tell holds up none after it
    assert engine.nights() == [(NIGHTS[3], 0), (NIGHTS[0], 0), (NIGHTS[1], 0), (NIGHTS[2], 0)]
    assert told == [set()], "a night filled in is not news"

    engine.asked.clear()
    engine.no_steps_on = set()
    _run()
    assert engine.nights() == [(NIGHTS[3], 0), (NIGHTS[1], 0)]
    engine.asked.clear()
    _run()
    assert engine.nights() == [(NIGHTS[3], 0)]
    assert {row.game_date for row in NightLine.select()} == set(NIGHTS)


def test_the_view_reads_the_season_a_night_and_a_player(engine):
    assert model_lines.season([]) is None and model_lines.night(NIGHTS[0]) is None and model_lines.player(WEMBY) is None
    _run()
    ModelScore.update(version="v1+near-2026-12-14").where(ModelScore.game_date >= NIGHTS[2]).execute()
    # a night from before the model had one of its steps
    ModelScore.update(steps={"steps": STEPS[:2], "said": [], "squared": []}).where(
        (ModelScore.game_date == NIGHTS[0]) & (ModelScore.days_ahead == 0)).execute()
    ideas = [{"id": "a", "name": "Teammates count more tonight", "short": "Teammates", "step": "recent", "part": "near",
              "since": "2026-12-14"}]
    season = model_lines.season(ideas)
    assert season.figures[:3] == ["points", "min", "pts"] and [step.key for step in season.steps] == STEPS
    assert [idea.short for idea in season.steps[1].ideas] == ["Teammates"] and season.steps[0].ideas == []
    assert [night.game_date for night in season.nights] == NIGHTS
    assert [night.changes for night in season.nights] == [[], [], ["Teammates"], []]
    assert [night.steps is None for night in season.nights] == [True, False, False, False]
    night = season.nights[1]
    assert (night.lines, night.projected[0], night.actual[0], len(night.steps.after)) == (2, 50.0, 48.0, 3)
    assert [(one.name, one.team) for one in season.players] == [
        ("Moved", "SAS"), ("Nikola Jokic", "DEN"), ("Stephon Castle", "SAS"), ("Victor Wembanyama", "SAS")]

    one = model_lines.night(NIGHTS[1])
    assert [(p.name, p.actual is None) for p in one.players] == [
        ("Nikola Jokic", False), ("Victor Wembanyama", False), ("Stephon Castle", True)]
    wemby = model_lines.player(WEMBY)
    assert (wemby.name, wemby.team, [n.game_date for n in wemby.nights]) == ("Victor Wembanyama", "SAS", NIGHTS)
    assert wemby.nights[2].actual[2] == 22.0
    # a night says which steps its players' own are told in: that first one's are not the page's
    assert one.steps == STEPS and len(one.players[1].steps) == 3
    assert model_lines.night(NIGHTS[0]).steps == STEPS[:2]
    ModelScore.update(steps=None).where(ModelScore.game_date == NIGHTS[0]).execute()
    assert model_lines.night(NIGHTS[0]).steps == []


def test_a_player_is_sent_as_he_was_stored_with_what_he_did(engine):
    _run()
    own, week_before = (next(players for as_of, night, players in engine.questions()
                             if night == NIGHTS[2] and (night - as_of).days == days) for days in (0, 7))
    wemby = own[WEMBY]
    assert wemby["line"]["min"] == 31.5 and set(wemby["line"]) == {"min", *LINE_KEYS}
    assert set(wemby["raw"]) == {"version", "rates", "near", "timeline", "parts"}
    assert wemby["raw"]["near"] is None and wemby["raw"]["parts"] == {"games_played": 12, "streak": 0}
    assert wemby["age"] == pytest.approx(22.9) and wemby["had"]["pts"] == 22.0
    # his average is of the games before the morning, not before the night
    assert wemby["average"]["games"] == 2 and wemby["average"]["line"]["pts"] == 20.5
    assert week_before[WEMBY]["average"]["games"] == 1
    assert own[CASTLE]["had"] is None and own[CASTLE]["average"] is None


def test_a_player_whose_team_changed_since_is_not_held_to_the_old_one(engine):
    _run()
    first = engine.questions()[0][2]
    assert MOVED in first                       # on his own morning he was a Spur, and sat
    a_week_on = next(players for as_of, night, players in engine.questions() if as_of == NIGHTS[0] and night == NIGHTS[1])
    assert set(a_week_on) == {WEMBY, CASTLE, JOKIC}


def test_a_later_run_scores_what_is_new_and_the_last_few_nights_again(engine):
    _run()
    engine.asked.clear()
    assert _run().records_processed == 1
    assert engine.nights() == [(NIGHTS[3], 0)]
    assert ModelScore.select().count() == 6

    engine.asked.clear()
    assert _run(force=True).records_processed == 6


def test_a_night_whose_batch_has_not_landed_waits(engine):
    run = PipelineRun.create(pipeline_name=LIVE_STATS_PIPELINE, started_at=datetime.utcnow(), status="success")
    PlayerGameStats.update(pipeline_run_id=run.id).where(PlayerGameStats.game == _game_id(3)).execute()
    _run()
    assert (NIGHTS[3], 0) not in engine.nights() and len(engine.asked) == 5


def test_a_night_the_engine_cannot_score_fails_the_run_and_the_next_takes_it_up(engine, monkeypatch):
    engine.fails_on = NIGHTS[2]
    result = _run()
    assert result.status == ApiStatus.ERROR and "features_timeout" in (result.error or result.message)
    assert ModelScore.select().count() == 3
    engine.fails_on = None
    engine.asked.clear()
    assert _run().status == ApiStatus.SUCCESS
    assert engine.nights() == [(NIGHTS[2], 7), (NIGHTS[2], 0), (NIGHTS[3], 0)]


def test_nothing_is_done_before_the_table_exists_or_a_morning_is_stored(engine):
    PlayerProjection.delete().execute()
    assert _run().status == ApiStatus.SUCCESS and engine.asked == []
    db.drop_tables([ModelScore])
    try:
        result = _run()
        assert result.status == ApiStatus.SUCCESS and result.records_skipped == 1
    finally:
        db.create_tables([ModelScore])


def test_the_page_reads_what_was_stored(engine):
    _run()
    card = model_scores.build_scorecard(days=8)
    assert (card.available, card.nights, card.since, card.until) == (True, 2, NIGHTS[2], NIGHTS[3])
    assert (card.points.lines, card.points.lean, card.scored_at is not None) == (4, 1.0, True)
    assert model_scores.build_scorecard(days=None, days_ahead=7).nights == 2
    assert not model_scores.build_scorecard(days=None, days_ahead=28).available

    night = model_scores.build_night(NIGHTS[1])
    assert (night.previous, night.next) == (NIGHTS[0], NIGHTS[2])
    assert [(p.name, p.had_points) for p in night.players] == [
        ("Victor Wembanyama", 21.0), ("Nikola Jokic", 24.0), ("Stephon Castle", None)]
    assert model_scores.build_night(NIGHTS[0]).previous is None
    assert model_scores.build_night(date(YEAR, 12, 2)) is None


def test_a_night_scored_for_the_first_time_says_what_it_finds(engine, monkeypatch, measured):
    finding = model_scores.ModelFinding(key="points_high", title="Lines ran 1.2 points high", detail="So.")
    monkeypatch.setattr(model_score, "findings", lambda nights: [finding])
    _run()
    assert measured("model.finding") == []      # the first run scores the season so far: a catch-up, not news
    ModelScore.delete().where(ModelScore.game_date == NIGHTS[3]).execute()
    _run()
    found = {point["subject"]: (point["outcome"], point.get("why")) for point in measured("model.finding")}
    assert found.pop("points_high") == ("failed", "Lines ran 1.2 points high")
    assert found and set(found.values()) == {("ok", None)}
    # The night scored again for the NBA's corrections is not a new one
    said = len(measured("model.finding"))
    _run()
    assert len(measured("model.finding")) == said
