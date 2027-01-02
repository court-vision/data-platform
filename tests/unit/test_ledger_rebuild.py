"""The move ledger's rebuild in the data platform (services/facts/ledger_rebuild.py, Rust plan
step 3b): moves read off the daily rosters, who made them, the request the features
service scores, the rows stored, and the pipeline that runs it. The reading half is the
backend's services/move_ledger.py moved here, so these are its tests moved with it."""

import json
from datetime import date, timedelta
from types import SimpleNamespace

import pytest
import requests
import responses
from typestry import features

from cv_core.league_scoring import resolve_league_scoring
from pipelines.context import PipelineContext
from pipelines.move_ledger import MoveLedgerFailed, MoveLedgerPipeline
from services.facts import ledger_rebuild as ml

pytestmark = pytest.mark.unit

OPENING = date(2026, 10, 20)
POINTS = resolve_league_scoring(None)
CATS = resolve_league_scoring(SimpleNamespace(
    scoring_type="categories", settings_synced_at=OPENING, point_weights={}, category_win_mode=None,
    categories=[{"key": "pts"}, {"key": "tov", "higher_is_better": False}, {"key": "fg_pct", "is_rate": True}],
))
FEATURES = "http://features.railway.internal:8080"
LEDGER = FEATURES + features.LEDGER_SCORE.path


def day(period: int, players: dict[int, int], team: int = 1, name: str = "Atlas", matchup: int = 1) -> ml.DayRoster:
    """A stored day: {ESPN id: slot id}; a player's name is P<id>."""
    return ml.DayRoster(
        provider_team_id=team, team_name=name, scoring_period_id=period,
        nba_date=OPENING + timedelta(days=period - 1), matchup_period_id=matchup,
        players={pid: (f"P{pid}", slot) for pid, slot in players.items()},
    )


def write(rid: int, period: int, adds=(), drops=(), source="you", team: int = 1, **extra) -> ml.CvWrite:
    return ml.CvWrite(roster_move_id=rid, team_id=21, provider_team_id=team, scoring_period_id=period,
                      source=source, adds=frozenset(adds), drops=frozenset(drops), **extra)


def change(period: int, adds=(), drops=(), team: int = 1) -> ml.Change:
    return ml.Change(day=day(period, {}, team=team),
                     adds=tuple((p, f"P{p}") for p in adds), drops=tuple((p, f"P{p}") for p in drops))


# ---------------------------- detecting changes ---------------------------- #


def test_a_change_is_a_roster_difference_between_stored_days():
    changes = ml.detect_changes([
        day(3, {10: 0, 11: 12, 12: 5}),
        day(1, {10: 0, 11: 0, 13: 12}),          # out of order on purpose
        day(2, {10: 0, 11: 12, 13: 12}),          # only a slot change: no move
    ])
    assert [(c.day.scoring_period_id, c.adds, c.drops) for c in changes] == [
        (3, ((12, "P12"),), ((13, "P13"),)),
    ]


def test_a_team_s_first_stored_day_and_a_gap_compare_with_what_was_stored():
    changes = ml.detect_changes([
        day(1, {10: 0}), day(4, {10: 0, 20: 12}),             # days 2-3 missing: the add counts from day 4
        day(1, {30: 0}, team=2, name="Rival"),
    ])
    assert [(c.day.provider_team_id, c.day.scoring_period_id, c.adds) for c in changes] == [(1, 4, ((20, "P20"),))]


# ---------------------------- who made it ---------------------------- #


def test_a_court_vision_write_names_its_move_and_pairs_its_add_with_its_drop():
    moves = ml.attribute([change(5, adds=[12], drops=[13])], [write(7, 4, adds=[12], drops=[13], source="lane")])
    assert len(moves) == 1
    m = moves[0]
    assert (m.add, m.drop, m.source, m.paired, m.write.roster_move_id) == ((12, "P12"), (13, "P13"), "lane", True, 7)


def test_a_write_explains_a_change_on_its_day_or_up_to_two_days_later():
    assert ml.attribute([change(6, adds=[12])], [write(7, 4, adds=[12])])[0].source == "you"
    assert ml.attribute([change(7, adds=[12])], [write(7, 4, adds=[12])])[0].source == "outside"
    assert ml.attribute([change(3, adds=[12])], [write(7, 4, adds=[12])])[0].source == "outside"   # before the write


def test_a_waiver_claim_that_was_won_is_the_pickup_that_put_it_in(monkeypatch):
    # usr.roster_moves as the backend leaves it: one claim that ESPN granted overnight, one that it didn't, and a lineup
    rows = [(7, 21, 20, "scheduled", [{"player_id": 50, "action": "add"}, {"player_id": 60, "action": "drop"}], "claim", "applied"),
            (8, 21, 20, "scheduled", [{"player_id": 51, "action": "add"}], "claim", "rejected"),
            (9, 21, 20, "you", [{"player_id": 52, "to_slot_id": 11}], "lineup", "applied")]

    def execute_sql(sql, params):
        found = []
        if "usr.roster_moves" in sql:
            kinds, statuses = params[:2]
            found = [r[:5] for r in rows if r[5] in kinds and r[6] in statuses]
        elif "usr.scheduled_pickups" in sql:
            found = [(4, 7, None)]
        return SimpleNamespace(fetchall=lambda: found)

    monkeypatch.setattr(ml, "db", SimpleNamespace(execute_sql=execute_sql))
    claim, = ml.load_writes({1: 21}, [day(21, {50: 0})])
    assert (claim.roster_move_id, claim.source, claim.adds, claim.drops) == (7, "scheduled", {50}, {60})
    # He came as the day began, and the claim went in the evening before
    move, = ml.attribute([change(21, adds=[50], drops=[60])], [claim])
    assert move.source == "scheduled" and move.write is claim


def test_the_newest_write_wins_and_explains_a_player_once():
    writes = [write(7, 3, adds=[12], source="scheduled"), write(8, 4, adds=[12], source="dime")]
    moves = ml.attribute([change(4, adds=[12]), change(5, adds=[12])], writes)
    assert [m.source for m in moves] == ["dime", "scheduled"]


def test_what_no_write_explains_is_outside_and_a_lone_swap_is_paired():
    moves = ml.attribute([change(5, adds=[12, 14], drops=[13])], [write(7, 5, adds=[14], source="you")])
    assert [(m.source, m.add, m.drop) for m in moves] == [
        ("you", (14, "P14"), None),
        ("outside", (12, "P12"), (13, "P13")),
    ]


def test_an_unclear_day_stays_unpaired():
    moves = ml.attribute([change(5, adds=[12, 14], drops=[13, 15])], [])
    assert [(m.add, m.drop) for m in moves] == [
        ((12, "P12"), None), ((14, "P14"), None), (None, (13, "P13")), (None, (15, "P15")),
    ]
    assert not any(m.paired for m in moves)


def test_a_write_on_another_team_explains_nothing_here():
    moves = ml.attribute([change(5, adds=[12], team=2)], [write(7, 5, adds=[12], team=1)])
    assert moves[0].source == "outside"


def test_held_through_is_the_last_day_the_add_stayed():
    days = [day(5, {12: 0}), day(6, {12: 12}), day(7, {}), day(8, {12: 0})]
    move = ml.Move(day=days[0], add=(12, "P12"), drop=None, source="you")
    assert ml.held_through(move, days) == (OPENING + timedelta(days=5)).isoformat()
    assert ml.held_through(ml.Move(day=days[0], add=None, drop=(1, "x"), source="you"), days) is None


# ---------------------------- the scoring request ---------------------------- #


def test_the_scoring_sent_is_the_league_s_counting_weights_or_its_categories():
    body = ml.scoring_body(resolve_league_scoring(SimpleNamespace(
        scoring_type="points", categories=None, category_win_mode=None, settings_synced_at=OPENING,
        point_weights={"pts": 1.0, "fg_pct": 5.0, "oreb": 0.0, "dd": 2.0},
    )))
    # a rate stat can't carry a weight and a zero adds nothing (PointsScoring)
    assert body == {"format": "points", "point_weights": [("pts", 1.0), ("dd", 2.0)], "categories": []}
    body = ml.scoring_body(CATS)
    assert body["format"] == "categories"
    assert body["categories"] == [
        {"key": "pts", "higher_is_better": True, "numerator": None, "denominator": None},
        {"key": "tov", "higher_is_better": False, "numerator": None, "denominator": None},
        {"key": "fg_pct", "higher_is_better": True, "numerator": "fgm", "denominator": "fga"},
    ]


def test_a_rate_stored_without_its_flag_is_still_sent_as_a_rate():
    # an older league_info: the backend's StatLine.get works fg_pct out from the key anyway
    scoring = resolve_league_scoring(SimpleNamespace(
        scoring_type="categories", settings_synced_at=OPENING, point_weights={}, category_win_mode=None,
        categories=[{"key": "fg_pct"}, {"key": "pts"}],
    ))
    assert ml.scoring_body(scoring)["categories"] == [
        {"key": "fg_pct", "higher_is_better": True, "numerator": "fgm", "denominator": "fga"},
        {"key": "pts", "higher_is_better": True, "numerator": None, "denominator": None},
    ]


def league_and_moves():
    days = [day(1, {10: 0, 13: 0}), day(2, {10: 0, 12: 0}), day(3, {10: 0, 12: 12}), day(4, {10: 0, 12: 0}),
            day(1, {30: 0}, team=2, name="Rival"), day(2, {31: 0}, team=2, name="Rival")]
    league = ml.League(key=ml.LeagueKey("espn", "123", 2027), days=days, cv_teams={1: 21})
    proposal = write(9, 2, adds=[12], drops=[13], source="dime", proposal_id=4,
                     forecast={"scoring": "points", "change": 6.5}, reason="two extra games")
    return league, ml.attribute(ml.detect_changes(days), [proposal])


def test_the_request_carries_each_move_its_matchup_s_end_and_the_add_s_active_days():
    league, moves = league_and_moves()
    d2 = OPENING + timedelta(days=1)
    games = {1641705: [(d2, {"pts": 30.0})], 113: [(d2, {"pts": 4.0})]}
    body = ml.ledger_request(league, moves, games=games, nba_ids={12: 1641705, 13: 113}, scoring=POINTS,
                             stats_through=d2, matchup_end=lambda _: d2 + timedelta(days=5))
    mine, rival = body["moves"]
    # Wemby sat on the bench (slot 12) on day 3: his active days are 2 and 4
    assert mine == {"day": d2.isoformat(), "matchup_end": (d2 + timedelta(days=5)).isoformat(),
                    "add": {"player_id": 1641705, "active_days": [d2.isoformat(), (d2 + timedelta(days=2)).isoformat()]},
                    "drop": {"player_id": 113}}
    # a rival's swap of players nobody maps to an NBA id still goes, with no games
    assert rival["add"] == {"player_id": None, "active_days": [d2.isoformat()]} and rival["drop"] == {"player_id": None}
    assert body["stats_through"] == d2.isoformat()
    assert body["games"] == [{"player_id": 113, "date": d2.isoformat(), "line": {"pts": 4.0}},
                             {"player_id": 1641705, "date": d2.isoformat(), "line": {"pts": 30.0}}]
    json.dumps(body)


def windows(net: float = 6.5) -> dict:
    w = {"start": "2026-10-21", "end": "2026-10-21", "complete": True, "add": None, "drop": None, "net": net}
    return {"day": w, "matchup": w, "two_weeks": w}


def test_build_rows_carries_who_made_it_the_forecast_and_the_two_week_net():
    league, moves = league_and_moves()
    rows = ml.build_rows(league, moves, [windows(16.0), windows(-2.0)], nba_ids={12: 112, 13: 113}, scoring=POINTS)
    mine, rival = rows
    assert (mine["source"], mine["team_id"], mine["roster_move_id"], mine["proposal_id"]) == ("dime", 21, 9, 4)
    assert (mine["add_nba_id"], mine["drop_nba_id"], mine["paired"], mine["format"]) == (112, 113, True, "points")
    assert mine["forecast"] == {"scoring": "points", "change": 6.5} and mine["reason"] == "two extra games"
    assert mine["net_points"] == 16.0
    assert mine["windows"]["held_through"] == (OPENING + timedelta(days=3)).isoformat()
    assert (rival["source"], rival["team_id"], rival["team_name"], rival["add_nba_id"]) == ("outside", None, "Rival", None)
    # each row carries its own team's last stored day, the day "still held" is read against
    assert mine["windows"]["through"] == (OPENING + timedelta(days=3)).isoformat()
    assert rival["windows"]["through"] == (OPENING + timedelta(days=1)).isoformat()
    json.dumps(rows, default=str)                       # the windows go into jsonb


def test_category_rows_have_no_net_points():
    league, moves = league_and_moves()
    rows = ml.build_rows(league, moves, [windows(), windows()], nba_ids={}, scoring=CATS)
    assert rows[0]["format"] == "categories" and rows[0]["net_points"] is None


def test_a_points_move_with_no_net_is_refused():
    """The contract has a window's net optional, for the leagues that have none: stored without
    one, a points league's move would count for nothing in every sum read off it."""
    league, moves = league_and_moves()
    short = windows()
    short["two_weeks"] = {k: v for k, v in short["two_weeks"].items() if k != "net"}
    with pytest.raises(ml.LedgerAnswerRefused, match="no net"):
        ml.build_rows(league, moves, [windows(), short], nba_ids={}, scoring=POINTS)
    assert ml.build_rows(league, moves, [short, short], nba_ids={}, scoring=CATS)[1]["net_points"] is None


def test_an_answer_short_of_a_move_is_refused():
    league, moves = league_and_moves()
    with pytest.raises(ValueError):
        ml.build_rows(league, moves, [windows()], nba_ids={}, scoring=POINTS)


# ---------------------------- the features service ---------------------------- #


def scorer():
    return ml.LedgerScorer(FEATURES, "features-token")


@responses.activate
def test_the_scorer_sends_the_request_and_reads_one_answer_per_move():
    responses.post(LEDGER, json={"moves": [windows(), windows()], "ms": 3.2})
    body = {"scoring": {}, "games": [], "moves": [{}, {}]}
    assert scorer().score(body, correlation_id="corr-9") == [windows(), windows()]
    request = responses.calls[0].request
    assert request.headers["Authorization"] == "Bearer features-token"
    assert request.headers["X-Correlation-ID"] == "corr-9"
    assert json.loads(request.body) == body


@responses.activate
@pytest.mark.parametrize("status,payload,failure", [
    (400, {"error": "bad", "code": "LEDGER_BAD_REQUEST"}, ml.LedgerScoringFailed),
    (503, {"error": "down"}, ml.LedgerScoringFailed),
    (200, {"moves": [windows()], "ms": 3.2}, ml.LedgerAnswerRefused),       # one answer for two moves
    (200, {"moves": [windows(), {"day": windows()["day"]}], "ms": 3.2}, ml.LedgerAnswerRefused),
    (200, ["not", "an", "answer"], ml.LedgerAnswerRefused),
])
def test_anything_else_fails_the_league(status, payload, failure):
    responses.post(LEDGER, json=payload, status=status)
    with pytest.raises(failure):
        scorer().score({"scoring": {}, "games": [], "moves": [{}, {}]})


@responses.activate
def test_an_unreachable_service_fails_the_league():
    responses.post(LEDGER, body=requests.ConnectionError("refused"))
    with pytest.raises(ml.LedgerScoringFailed, match="features_ConnectionError"):
        scorer().score({"scoring": {}, "games": [], "moves": []})


def test_the_scorer_is_off_until_both_settings_are_set():
    assert not ml.LedgerScorer(None, "t").enabled and not ml.LedgerScorer(FEATURES, None).enabled
    settings = SimpleNamespace(features_server_endpoint=FEATURES + "/", features_token=None)
    assert not ml.ledger_scorer_from_settings(settings).enabled
    settings.features_token = SimpleNamespace(get_secret_value=lambda: "t")
    assert ml.ledger_scorer_from_settings(settings).enabled


# ---------------------------- the pipeline ---------------------------- #


def pipeline(monkeypatch, enabled: bool):
    p = MoveLedgerPipeline()
    p.scorer = ml.LedgerScorer(FEATURES if enabled else None, "t")
    return p


@pytest.mark.parametrize("failure", [RuntimeError("a read failed"), ml.LedgerAnswerRefused("a move with no net")])
def test_each_league_is_rebuilt_here_and_a_failed_one_fails_the_run(monkeypatch, failure):
    # A failed run, not a successful one with a failure counted: the post-game batch
    # skips a pipeline that already succeeded that night, so only this gets retried.
    keys = [ml.LeagueKey("espn", "1001", 2027), ml.LeagueKey("espn", "2002", 2027), ml.LeagueKey("espn", "3003", 2027)]
    monkeypatch.setattr(ml, "active_leagues", lambda today: keys)

    def rebuild(key, scorer, correlation_id=None):
        if key.provider_league_id == "2002":
            raise failure
        return ml.LeagueRebuild(key=key, days=14, moves=9, by_source={"you": 3, "outside": 6})

    monkeypatch.setattr(ml, "rebuild_league", rebuild)
    ctx = PipelineContext("move_ledger")
    with pytest.raises(MoveLedgerFailed, match="1 of 3 leagues not rebuilt: 2002/2027"):
        pipeline(monkeypatch, enabled=True).execute(ctx)
    assert (ctx.records_processed, ctx.records_failed) == (2, 1)


@pytest.mark.parametrize("reason,counted", [
    ("features_ConnectionError", "features_ConnectionError"),
    ("features_http_404: not found", "features_http_404"),
    ("features_http_503: busy", "features_http_503"),
    ("features_http_400: LEDGER_BAD_REQUEST", "features_http_400"),
])
def test_a_league_the_features_service_can_t_score_stops_and_fails_the_run(monkeypatch, reason, counted):
    # No fallback since step 7: the rest of the leagues would wait out the same failure,
    # so the run stops there and the next poll rebuilds every league again.
    keys = [ml.LeagueKey("espn", "1001", 2027), ml.LeagueKey("espn", "2002", 2027), ml.LeagueKey("espn", "3003", 2027)]
    monkeypatch.setattr(ml, "active_leagues", lambda today: keys)
    tried = []

    def rebuild(key, scorer, correlation_id=None):
        tried.append(key.provider_league_id)
        if key.provider_league_id == "2002":
            raise ml.LedgerScoringFailed(reason)
        return ml.LeagueRebuild(key=key, days=14, moves=9, by_source={"you": 9})

    monkeypatch.setattr(ml, "rebuild_league", rebuild)
    ctx = PipelineContext("move_ledger")
    with pytest.raises(MoveLedgerFailed, match=f"could not score 2002/2027 \\({counted}\\)"):
        pipeline(monkeypatch, enabled=True).execute(ctx)
    assert tried == ["1001", "2002"]
    assert (ctx.records_processed, ctx.records_failed) == (1, 1)


def test_every_league_rebuilt_is_a_successful_run(monkeypatch):
    keys = [ml.LeagueKey("espn", "1001", 2027), ml.LeagueKey("espn", "2002", 2027)]
    monkeypatch.setattr(ml, "active_leagues", lambda today: keys)
    monkeypatch.setattr(ml, "rebuild_league", lambda key, scorer, correlation_id=None: ml.LeagueRebuild(
        key=key, days=3, moves=0, by_source={}))
    ctx = PipelineContext("move_ledger")
    pipeline(monkeypatch, enabled=True).execute(ctx)
    assert (ctx.records_processed, ctx.records_failed) == (2, 0)


def test_no_active_league_is_a_quiet_night(monkeypatch):
    monkeypatch.setattr(ml, "active_leagues", lambda today: [])
    monkeypatch.setattr(ml, "rebuild_league", lambda *a, **k: pytest.fail("nothing to rebuild"))
    ctx = PipelineContext("move_ledger")
    pipeline(monkeypatch, enabled=True).execute(ctx)
    assert (ctx.records_processed, ctx.records_failed) == (0, 0)


def test_without_the_features_service_the_run_fails(monkeypatch):
    monkeypatch.setattr(ml, "active_leagues", lambda today: pytest.fail("not read without a scorer"))
    ctx = PipelineContext("move_ledger")
    with pytest.raises(MoveLedgerFailed, match="not configured"):
        pipeline(monkeypatch, enabled=False).execute(ctx)
    assert (ctx.records_processed, ctx.records_failed) == (0, 1)
