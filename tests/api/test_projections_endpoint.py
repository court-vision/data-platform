"""
/v1/dashboard/projections: token-gated, the page's payload, a preview that
writes nothing, and the two writes — each followed by a republish. The
database read, the backend call and the pipeline run are stubbed. The lines
are the pricing engine's (step 6b of "Facts in Python, processing in Rust");
here its stand-in works them out with the Python model from what the editor
sends (tests/engine_standin.py), and can be taken away.

The season's notes have the same four routes of their own (the Live rankings
plan, step 3): a note tried on the live projection, a save and a retire that
rebuild the live projection and leave the preseason one alone, and the news a
note can cite. A note tried on is priced by the pricing engine (step 6a of
"Facts in Python, processing in Rust"); here its stand-in answers with the
Python live model (tests/engine_standin.py), and can be taken away.

The analyst's morning digest (step 4) is one read-only route: the day asked
for, the month from the backend's ledger, and nothing run.
"""

import os
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import projections
from db.models.nba import ProjectionAdjustment
from schemas.analyst import AnalystDigest, DigestRead, DigestSide
from schemas.pipeline import PipelineResult
from schemas.projections import EvidenceItem
from services import analyst_digest
from services import live_projection_inputs as live_inputs
from services import projection_editor as editor
from services import projection_notes as notes
from services.analyst_client import Month
from services.live_projection_shapes import BoxLine, Prior
from services.projection_inputs import ProjectionInputs
from services.projection_shapes import LINE_KEYS, Coefficients, EspnLine, HistoryRow
from services.valuation_client import StandardRank, Valuation
from tests import engine_standin

pytestmark = pytest.mark.api

_AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}
BASE = "/v1/dashboard/projections"
FLAT = Coefficients(curve={}, gp_beta=[0.72, 0, 0, 0, 0, 0, 0, 0, 0], weights=(7, 2, 1),
                    reg_minutes=0.0, reg_games=0.0, gp_shrink=0.0, espn_weight=0.5, version="test-1")
PER_MIN = {"pts": 0.6, "reb": 0.2, "ast": 0.15, "stl": 0.03, "blk": 0.02, "tov": 0.06,
           "fgm": 0.22, "fga": 0.46, "fg3m": 0.07, "fg3a": 0.19, "ftm": 0.09, "fta": 0.11,
           "oreb": 0.04, "dreb": 0.16}


def _history(pid, mpg):
    minutes = 70 * mpg
    return HistoryRow(player_id=pid, season=2025, gp=70, minutes=minutes,
                      totals={k: v * minutes for k, v in PER_MIN.items()} | {"dd2": 0.0, "td3": 0.0},
                      age=27.0, from_year=2018)


def _state(records=None) -> editor.EditorState:
    inputs = ProjectionInputs(
        season="2026-27", target=2026,
        history={1: [_history(1, 34.0)], 2: [_history(2, 24.0)]},
        espn={1: EspnLine(per_game={k: 1.0 for k in LINE_KEYS} | {"pts": 27.0}, minutes=34.0, games=72.0)},
        espn_as_of=date(2026, 9, 30), current={1: "DEN", 2: "PHX"}, roster={1, 2},
        per_day={}, coeffs=FLAT, records=records or {},
    )
    return editor.EditorState(inputs=inputs, players={1: ("Star", "G"), 2: ("Vet", "F")},
                              market={1: (1, 2)}, published_as_of=date(2026, 10, 1))


def _record(**fields) -> ProjectionAdjustment:
    base = dict(id=77, player=2, season="2026-27", kind="role", note="starting now", author="jp",
                created_at=datetime(2026, 10, 1, 12, 0))
    base.update(fields)
    return ProjectionAdjustment(**base)


def _ranked(players: list[dict]) -> Valuation:
    """A stand-in backend: more minutes is a better rank, in both formats."""
    order = sorted(players, key=lambda p: -p["line"]["min"])
    return Valuation(
        available=True, league_size=12, rounds=13, playoff_weight=2.0, playoff_weeks=(20, 21, 22, 23),
        ranks={p["player_id"]: StandardRank(p["player_id"], i, 30.0, i, 28.0) for i, p in enumerate(order, start=1)},
    )


@pytest.fixture
def client(monkeypatch):
    app = FastAPI()
    app.include_router(projections.router, prefix="/v1")
    state = _state()
    seen = SimpleNamespace(valued=[], runs=[], state=state)

    def valuation(players):
        seen.valued.append(players)
        return _ranked(players)

    async def run_pipeline(name, **kwargs):
        seen.runs.append((name, kwargs))
        return PipelineResult(status="success", message="ok", started_at="2026-10-01T12:00:00", records_processed=2)

    monkeypatch.setattr(editor, "load_state", lambda season: seen.state)
    monkeypatch.setattr(projections, "_valuation", valuation)
    monkeypatch.setattr(projections, "run_pipeline", run_pipeline)
    # The pricing engine works the lines out; its stand-in answers from the request alone
    seen.engine = engine_standin.install(monkeypatch)
    seen.http = TestClient(app)
    return seen


@pytest.mark.parametrize("method, path", [
    ("get", BASE), ("post", f"{BASE}/preview"), ("put", f"{BASE}/2/adjustment"),
    ("delete", f"{BASE}/2/adjustment"), ("get", f"{BASE}/2/adjustments"),
    ("post", f"{BASE}/note/preview"), ("put", f"{BASE}/2/note"), ("delete", f"{BASE}/2/note"),
    ("get", f"{BASE}/2/news"), ("get", f"{BASE}/analyst"),
])
def test_every_route_needs_the_token(client, method, path):
    assert getattr(client.http, method)(path).status_code in (401, 403)
    assert client.valued == [] and client.runs == []


def test_the_page_lists_every_projected_player(client):
    res = client.http.get(BASE, headers=_AUTH)

    assert res.status_code == 200
    body = res.json()
    assert body["message"] == "2 players, 0 adjusted"
    data = body["data"]
    assert (data["season"], data["coefficients_version"], data["espn_as_of"]) == ("2026-27", "test-1", "2026-09-30")
    assert data["ranks_available"] is True and data["league"]["playoff_weeks"] == [20, 21, 22, 23]
    assert data["unpublished"] == 2                       # nothing is published in this fixture
    star, vet = data["players"]
    assert (star["name"], star["ranks"], star["espn_ranks"]) == (
        "Star", {"points": 1, "categories": 1}, {"points": 1, "categories": 2})
    assert star["espn"]["pts"] == 27.0 and star["statistical"]["min"] == 34.0
    # Defaults are on the wire, so the generated types need no undefined checks.
    assert vet["espn"] is None and vet["adjustment"] is None and vet["espn_ranks"] == {"points": None, "categories": None}
    # One valuation call, for the whole pool, with lines as the pipeline stores them.
    (sent,) = client.valued
    assert [p["player_id"] for p in sent] == [1, 2] and sent[1]["line"]["min"] == 24.0
    # And one question to the engine, carrying everything the lines are built from.
    (asked,) = client.engine.preseasons()
    assert (asked["target"], asked["roster"], asked["coefficients"]["version"]) == (2026, [1, 2], "test-1")
    assert [row["player_id"] for row in asked["history"]] == [1, 2] and asked["adjustments"] == []
    assert [line["player_id"] for line in asked["espn"]] == [1]


def test_without_the_engine_the_page_says_so_and_values_nothing(client):
    client.engine.down = "features_timeout"

    res = client.http.get(BASE, headers=_AUTH)

    assert res.status_code == 503
    assert res.json()["detail"] == (
        "The projection can't be worked out right now: the pricing engine did not answer (features_timeout). "
        "Try again in a minute")
    assert client.valued == [] and client.runs == []


def test_a_preview_values_the_pool_twice_and_writes_nothing(client, monkeypatch):
    wrote = []
    monkeypatch.setattr(ProjectionAdjustment, "record", classmethod(lambda cls, *a, **k: wrote.append(a)))

    res = client.http.post(f"{BASE}/preview", headers=_AUTH,
                           json={"player_id": 2, "adjustment": {"minutes": 36, "games": 75}})

    assert res.status_code == 200
    data = res.json()["data"]
    assert (data["before"]["final"]["min"], data["after"]["final"]["min"]) == (24.0, 36.0)
    assert data["after"]["final"]["games"] == 75.0
    # 36 minutes outranks the star's blended 34.
    assert (data["before"]["ranks"]["points"], data["after"]["ranks"]["points"]) == (2, 1)
    assert len(client.valued) == 2 and wrote == [] and client.runs == []
    # The engine is asked for the league as it stands, then with the change in place.
    before, after = client.engine.preseasons()
    assert before["adjustments"] == []
    assert after["adjustments"] == [{"player_id": 2, "id": None, "minutes": 36.0, "games": 75.0,
                                     "games_available": None, "usage": None, "rates": {}}]
    assert {key: after[key] for key in after if key != "adjustments"} == {
        key: before[key] for key in before if key != "adjustments"}


def test_without_the_engine_a_preview_says_so(client, monkeypatch):
    wrote = []
    monkeypatch.setattr(ProjectionAdjustment, "record", classmethod(lambda cls, *a, **k: wrote.append(a)))
    client.engine.down = "features_http_503"

    res = client.http.post(f"{BASE}/preview", headers=_AUTH, json={"player_id": 2, "adjustment": {"minutes": 36}})

    assert res.status_code == 503 and "the pricing engine did not answer (features_http_503)" in res.json()["detail"]
    assert client.valued == [] and wrote == [] and client.runs == []


def test_part_of_a_league_is_not_shown_as_the_league(client):
    """An answer that is not the whole league (here: the changed player left out) is no answer."""
    client.engine.edit = lambda answer: {**answer, "players": answer["players"][:1]}

    res = client.http.post(f"{BASE}/preview", headers=_AUTH, json={"player_id": 2, "adjustment": {"minutes": 36}})

    assert res.status_code == 503 and "(features_partial_answer)" in res.json()["detail"]


def test_previewing_no_adjustment_shows_the_line_without_the_live_one(client):
    client.state = _state({2: _record(minutes=36.0)})
    res = client.http.post(f"{BASE}/preview", headers=_AUTH, json={"player_id": 2, "adjustment": None})
    data = res.json()["data"]
    assert (data["before"]["final"]["min"], data["after"]["final"]["min"]) == (36.0, 24.0)
    assert (data["before"]["ranks"]["points"], data["after"]["ranks"]["points"]) == (1, 2)


def test_a_preview_of_someone_not_projected_is_a_404(client):
    res = client.http.post(f"{BASE}/preview", headers=_AUTH, json={"player_id": 999, "adjustment": {"games": 60}})
    assert res.status_code == 404


@pytest.mark.parametrize("adjustment", [
    {"minutes": 60}, {"games": 90}, {"usage": 0}, {"usage": 2.5},
    {"rates": {"vibes": 1.1}}, {"rates": {"blk": 0}}, {"rates": {"blk": 4}}, {"return_date": "soon"},
])
def test_an_impossible_change_is_refused(client, adjustment):
    res = client.http.post(f"{BASE}/preview", headers=_AUTH, json={"player_id": 2, "adjustment": adjustment})
    assert res.status_code == 422


def test_saving_writes_one_version_and_republishes(client, monkeypatch):
    calls = []

    def record(cls, player_id, season, **fields):
        calls.append((player_id, season, fields))
        return _record(minutes=fields["minutes"], games=fields["games"], rates=fields["rates"],
                       source_url=fields["source_url"], author=fields["author"])

    monkeypatch.setattr(ProjectionAdjustment, "record", classmethod(record))
    monkeypatch.setattr(editor, "player_exists", lambda pid: True)

    res = client.http.put(f"{BASE}/2/adjustment", headers=_AUTH, json={
        "kind": "role", "minutes": 32, "games": 66, "rates": {"blk": 1.1},
        "note": "  starting now  ", "source_url": " ", "author": "jp",
    })

    assert res.status_code == 200
    body = res.json()
    assert body["message"] == "Adjustment saved and the projection republished"
    assert body["data"]["published"] is True and body["data"]["pipeline"]["records_processed"] == 2
    assert (body["data"]["adjustment"]["id"], body["data"]["adjustment"]["state"]) == (77, "live")
    ((player_id, season, fields),) = calls
    assert (player_id, season) == (2, os.environ["NBA_SEASON"])
    assert fields == {
        "kind": "role", "minutes": 32.0, "games": 66, "return_date": None, "usage": None,
        "rates": {"blk": 1.1}, "note": "starting now", "source_url": None, "author": "jp",
    }
    # The republish runs outside the preseason window too: a save is deliberate.
    assert client.runs == [("cv_projection", {"options": {"force": True}})]


def test_a_failed_republish_keeps_the_save_and_says_so(client, monkeypatch):
    async def failing(name, **kwargs):
        return PipelineResult(status="server_error", message="boom", started_at="2026-10-01T12:00:00", error="boom")

    monkeypatch.setattr(projections, "run_pipeline", failing)
    monkeypatch.setattr(ProjectionAdjustment, "record", classmethod(lambda cls, *a, **k: _record(games=60)))
    monkeypatch.setattr(editor, "player_exists", lambda pid: True)

    res = client.http.put(f"{BASE}/2/adjustment", headers=_AUTH,
                          json={"kind": "injury_current", "games": 60, "note": "out six weeks"})

    assert res.status_code == 200
    body = res.json()
    assert body["message"] == "Adjustment saved; the projection was not republished"
    assert body["data"]["published"] is False and body["data"]["adjustment"]["games"] == 60
    assert body["data"]["adjustment"]["author"] == "jp"


@pytest.mark.parametrize("body", [
    {"kind": "role", "note": "no numbers at all"},                       # changes nothing
    {"kind": "role", "minutes": 30, "note": "   "},                      # no reason given
    {"kind": "role", "minutes": 30},                                     # no note
    {"kind": "vibes", "minutes": 30, "note": "why"},                     # not a kind
    {"kind": "role", "minutes": 30, "note": "why", "author": ""},        # nobody
])
def test_a_save_that_says_nothing_is_refused(client, monkeypatch, body):
    monkeypatch.setattr(editor, "player_exists", lambda pid: True)
    res = client.http.put(f"{BASE}/2/adjustment", headers=_AUTH, json=body)
    assert res.status_code == 422 and client.runs == []


def test_saving_for_a_player_who_does_not_exist_is_a_404(client, monkeypatch):
    monkeypatch.setattr(editor, "player_exists", lambda pid: False)
    res = client.http.put(f"{BASE}/999/adjustment", headers=_AUTH,
                          json={"kind": "role", "minutes": 30, "note": "why"})
    assert res.status_code == 404 and client.runs == []
    assert client.http.put(f"{BASE}/0/adjustment", headers=_AUTH,
                           json={"kind": "role", "minutes": 30, "note": "why"}).status_code == 422


def test_retiring_withdraws_the_live_one_and_republishes(client, monkeypatch):
    retired = []
    monkeypatch.setattr(ProjectionAdjustment, "retire",
                        classmethod(lambda cls, pid, season: retired.append((pid, season)) or 1))

    res = client.http.delete(f"{BASE}/2/adjustment", headers=_AUTH)

    assert res.status_code == 200
    body = res.json()
    assert body["message"] == "Adjustment retired and the projection republished"
    assert body["data"]["adjustment"] is None and body["data"]["published"] is True
    assert retired == [(2, os.environ["NBA_SEASON"])] and len(client.runs) == 1


def test_retiring_nothing_is_a_404_and_runs_nothing(client, monkeypatch):
    monkeypatch.setattr(ProjectionAdjustment, "retire", classmethod(lambda cls, pid, season: 0))
    res = client.http.delete(f"{BASE}/2/adjustment", headers=_AUTH)
    assert res.status_code == 404 and client.runs == []


def test_history_lists_every_version_newest_first(client, monkeypatch):
    versions = [editor.adjustment_entry(_record()),
                editor.adjustment_entry(_record(id=70, minutes=30.0, superseded_by=77))]
    monkeypatch.setattr(editor, "adjustment_history", lambda pid, season: versions)

    res = client.http.get(f"{BASE}/2/adjustments", headers=_AUTH)

    assert res.status_code == 200
    data = res.json()["data"]
    assert (data["player_id"], data["season"]) == (2, os.environ["NBA_SEASON"])
    assert [(v["id"], v["state"]) for v in data["versions"]] == [(77, "live"), (70, "superseded")]


# ---- notes in season -----------------------------------------------------------------------

TODAY = date(2026, 11, 16)
AHEAD = [TODAY + timedelta(days=2 * i) for i in range(8)]
LIVE_PER_MINUTE = {k: PER_MIN[k] for k in ("pts", "reb", "ast", "stl", "blk", "tov", "fgm", "fga", "fg3m", "fg3a",
                                           "ftm", "fta")}


def _morning() -> live_inputs.LiveInputs:
    """Nov 16: the star (1) and the vet (2) have played all eight of DEN's games, with eight to go."""
    lines = [
        BoxLine(player_id=pid, team="DEN", game_id=f"g{g}", game_date=TODAY - timedelta(days=16 - 2 * g),
                minutes=mpg, stats={k: v * mpg for k, v in LIVE_PER_MINUTE.items()})
        for g in range(8) for pid, mpg in ((1, 34.0), (2, 24.0))
    ]
    priors = {pid: Prior(minutes=mpg, games=70.0, per_game={k: v * mpg for k, v in LIVE_PER_MINUTE.items()})
              for pid, mpg in ((1, 34.0), (2, 24.0))}
    return live_inputs.LiveInputs(
        season="2026-27", as_of=TODAY, lines=lines, ahead={"DEN": AHEAD}, priors=priors, prior_source="cv",
        prior_as_of=date(2026, 10, 20), teams={1: "DEN", 2: "DEN"}, ages={},
    )


@pytest.fixture
def season(client, monkeypatch):
    """The note routes on the morning above, with nothing stored and every write watched."""
    client.recorded = []
    # The pricing engine is asked about a note tried on (step 6a of "Facts in Python, processing
    # in Rust"). Its stand-in answers with the Python live model on the morning above
    client.engine.morning_for = lambda body: _morning()

    def record(cls, player_id, season, **fields):
        client.recorded.append((player_id, season, fields))
        return _record(id=91, player=player_id, scope="season", kind=fields["kind"], minutes=fields["minutes"],
                       return_date=fields["return_date"], review_date=fields["review_date"],
                       evidence=fields["evidence"], author=fields["author"])

    monkeypatch.setattr(notes, "today_et", lambda now=None: TODAY)
    monkeypatch.setattr(projections, "_eastern_now", lambda: datetime(2026, 11, 16, 9, 0))
    monkeypatch.setattr(ProjectionAdjustment, "record", classmethod(record))
    monkeypatch.setattr(editor, "player_exists", lambda pid: pid in (1, 2))
    monkeypatch.setattr(notes, "evidence_for", lambda ids: ([{"type": "news", "id": i, "headline": "out"} for i in ids], []))
    monkeypatch.setattr(editor, "adjustment_history",
                        lambda pid, season: [editor.adjustment_entry(_record(id=91, scope="season", minutes=20.0))])
    return client


def test_a_note_tried_on_is_priced_by_the_engine_and_writes_nothing(season):
    res = season.http.post(f"{BASE}/note/preview", headers=_AUTH,
                           json={"player_id": 1, "note": {"return_date": AHEAD[4].isoformat(), "minutes": 28,
                                                          "until_date": AHEAD[5].isoformat()}})

    assert res.status_code == 200, res.text
    body = res.json()
    assert body["message"] == "Preview computed; nothing was saved"
    data = body["data"]
    assert (data["player_id"], data["as_of"]) == (1, TODAY.isoformat())
    # Out for the four games before the date, then two at 28 minutes, then his own
    first, limit, own = data["after"]["stretches"]
    assert (first["first"], first["last"], first["games"], first["chance"]) == (
        AHEAD[0].isoformat(), AHEAD[3].isoformat(), 4, 0.0)
    assert (limit["first"], limit["last"], limit["minutes"]) == (AHEAD[4].isoformat(), AHEAD[5].isoformat(), 28.0)
    assert (own["first"], own["last"], own["minutes"]) == (AHEAD[6].isoformat(), AHEAD[7].isoformat(), 34.0)
    assert [(s["first"], s["games"], s["minutes"]) for s in data["before"]["stretches"]] == [
        (AHEAD[0].isoformat(), 8, 34.0)]
    assert data["after"]["line"]["games"] < data["before"]["line"]["games"] - 3
    assert data["standing"] == {"state": "in_force", "games": True, "role": True, "reasons": []}
    # The engine is asked once, for the season and the Eastern day, about the note as a save at
    # this moment would store it: written now (Eastern), read again in two weeks. A range around
    # the date is the page's own; the model prices the date
    assert season.engine.asked == [("/v1/morning/try", {
        "season": os.environ["NBA_SEASON"], "as_of": TODAY.isoformat(), "analyst_notes": True, "player_id": 1,
        "note": {"written": "2026-11-16T09:00:00",
                 "review_date": (TODAY + timedelta(days=notes.DEFAULT_REVIEW_DAYS)).isoformat(),
                 "minutes": 28.0, "usage": None, "out_for_season": False, "return_date": AHEAD[4].isoformat(),
                 "until_date": AHEAD[5].isoformat(), "depends_on": None},
    })]
    # It is a price, not a rank, and nothing is written or run
    assert season.recorded == [] and season.runs == [] and season.valued == []


def test_a_note_is_tried_on_the_projection_the_board_reads(season, monkeypatch):
    """Live, the day's projection has the analyst's notes under the ones written here, so the
    preview's "as it stands" reads them too; in shadow neither does."""
    body = {"player_id": 1, "note": {"return_date": AHEAD[4].isoformat(), "minutes": 28,
                                     "until_date": AHEAD[5].isoformat()}}
    assert projections.settings.analyst_live is True
    assert season.http.post(f"{BASE}/note/preview", headers=_AUTH, json=body).status_code == 200

    monkeypatch.setattr(projections.settings, "analyst_live", False)
    assert season.http.post(f"{BASE}/note/preview", headers=_AUTH, json=body).status_code == 200
    assert [asked["analyst_notes"] for asked in season.engine.tries()] == [True, False]


def test_trying_no_note_asks_about_him_with_none_and_a_review_date_given_is_the_one_asked(season):
    res = season.http.post(f"{BASE}/note/preview", headers=_AUTH, json={"player_id": 2, "note": None})
    assert res.status_code == 200, res.text
    assert res.json()["data"]["standing"] is None
    assert season.engine.tries()[-1]["note"] is None

    past = (TODAY - timedelta(days=1)).isoformat()
    res = season.http.post(f"{BASE}/note/preview", headers=_AUTH,
                           json={"player_id": 2, "note": {"minutes": 30}, "review_date": past})
    assert res.status_code == 200, res.text
    assert season.engine.tries()[-1]["note"]["review_date"] == past
    # A note past its review date is no longer applied: the preview says so and moves nothing
    data = res.json()["data"]
    assert data["standing"]["state"] == "review_due" and data["after"] == data["before"]


@pytest.mark.parametrize("reason", ["features_not_configured", "features_timeout", "features_http_503"])
def test_a_note_tried_on_while_the_engine_is_away_is_a_503_that_says_so(season, reason):
    """There is no other model to price a note with: the page is told to try again."""
    season.engine.down = reason

    res = season.http.post(f"{BASE}/note/preview", headers=_AUTH, json={"player_id": 1, "note": {"minutes": 30}})

    assert res.status_code == 503
    assert res.json()["detail"] == (
        f"The preview can't be worked out right now: the pricing engine did not answer ({reason}). "
        "Try again in a minute"
    )
    assert season.recorded == [] and season.runs == []


def test_an_answer_about_another_player_or_morning_is_no_preview(season):
    def another_player(answer: dict) -> dict:
        return answer | {"player_id": 2}

    season.engine.edit = another_player
    res = season.http.post(f"{BASE}/note/preview", headers=_AUTH, json={"player_id": 1, "note": {"minutes": 30}})
    assert res.status_code == 503 and "features_wrong_morning" in res.json()["detail"]


def test_a_note_tried_on_someone_the_live_model_does_not_project_is_a_404(season):
    res = season.http.post(f"{BASE}/note/preview", headers=_AUTH, json={"player_id": 999, "note": {"minutes": 30}})
    assert res.status_code == 404 and "not in the live projection" in res.json()["detail"]


@pytest.mark.parametrize("note", [
    {},                                                                  # states nothing
    {"until_date": "2026-12-01"},                                        # an end with nothing to end
    {"depends_on_player_id": 1},
    {"out_for_season": True, "return_date": "2026-12-08"},               # gone and coming back
    {"return_earliest": "2026-12-01"},                                   # a range around nothing
    {"return_date": "2026-12-08", "return_earliest": "2026-12-09"},
    {"return_date": "2026-12-08", "return_latest": "2026-12-07"},
    {"minutes": 60}, {"usage": 0}, {"usage": 2.5}, {"return_date": "soon"},
    {"minutes": 30, "rates": {"blk": 1.1}},                              # a note sets no per-stat multiplier
    {"minutes": 30, "games": 60},                                        # nor a games target
])
def test_a_note_that_does_not_hold_together_is_refused(season, note):
    preview = season.http.post(f"{BASE}/note/preview", headers=_AUTH, json={"player_id": 2, "note": note})
    save = season.http.put(f"{BASE}/2/note", headers=_AUTH, json={"kind": "role", "note": "why"} | note)
    assert (preview.status_code, save.status_code) == (422, 422)
    assert season.recorded == [] and season.runs == []


def test_saving_a_note_writes_one_season_row_and_rebuilds_the_live_projection(season):
    res = season.http.put(f"{BASE}/2/note", headers=_AUTH, json={
        "kind": "injury_return", "return_date": "2026-11-20", "return_earliest": "2026-11-18",
        "return_latest": "2026-11-24", "minutes": 20, "usage": 0.9, "until_date": "2026-12-04",
        "depends_on_player_id": 1, "confidence": "likely", "evidence_news_ids": [5, 5, 8],
        "note": "  back on a limit  ", "source_url": " ", "author": "jp",
    })

    assert res.status_code == 200, res.text
    body = res.json()
    assert body["message"] == "Note saved and the live projection rebuilt"
    assert body["data"]["rebuilt"] is True and body["data"]["pipeline"]["records_processed"] == 2
    assert (body["data"]["note"]["id"], body["data"]["note"]["scope"]) == (91, "season")
    ((player_id, season_label, fields),) = season.recorded
    assert (player_id, season_label) == (2, os.environ["NBA_SEASON"])
    assert fields == {
        "scope": "season", "kind": "injury_return", "minutes": 20.0, "usage": 0.9, "games": None,
        "return_date": date(2026, 11, 20), "return_earliest": date(2026, 11, 18), "return_latest": date(2026, 11, 24),
        "until_date": date(2026, 12, 4), "depends_on_player": 1,
        "evidence": [{"type": "news", "id": 5, "headline": "out"}, {"type": "news", "id": 5, "headline": "out"},
                     {"type": "news", "id": 8, "headline": "out"}],
        "confidence": "likely", "review_date": TODAY + timedelta(days=14),
        "note": "back on a limit", "source_url": None, "author": "jp",
    }
    # The live projection, and never the preseason one: a note cannot rewrite the prior
    assert season.runs == [("live_projection", {"options": {"rebuild": True}})]


def test_a_season_written_off_is_stored_as_no_games_and_keeps_the_review_date_given(season):
    res = season.http.put(f"{BASE}/2/note", headers=_AUTH, json={
        "kind": "injury_current", "out_for_season": True, "review_date": "2027-01-15", "note": "Achilles"})

    assert res.status_code == 200, res.text
    fields = season.recorded[0][2]
    assert (fields["games"], fields["return_date"], fields["review_date"], fields["evidence"]) == (
        0, None, date(2027, 1, 15), None)
    assert fields["author"] == "dashboard"


def test_a_rebuild_that_stored_nothing_keeps_the_note_and_says_so(season, monkeypatch):
    async def nothing_stored(name, **kwargs):
        return PipelineResult(status="success", message="day over", started_at="2026-11-16T05:00:00",
                              records_processed=0, records_skipped=1)

    monkeypatch.setattr(projections, "run_pipeline", nothing_stored)
    res = season.http.put(f"{BASE}/2/note", headers=_AUTH, json={"kind": "role", "minutes": 30, "note": "starting"})

    assert res.status_code == 200
    body = res.json()
    assert body["message"] == "Note saved; the live projection reads it on its next run"
    assert body["data"]["rebuilt"] is False and body["data"]["note"]["id"] == 91 and len(season.recorded) == 1

    async def failing(name, **kwargs):
        return PipelineResult(status="server_error", message="boom", started_at="2026-11-16T05:00:00", error="boom")

    # A rebuild that failed (the pricing engine builds the projection and may not answer) keeps
    # the note too, and says the day's projection is still the one without it
    monkeypatch.setattr(projections, "run_pipeline", failing)
    res = season.http.put(f"{BASE}/2/note", headers=_AUTH, json={"kind": "role", "minutes": 30, "note": "starting"})
    assert res.status_code == 200 and res.json()["data"]["rebuilt"] is False
    assert res.json()["message"] == (
        "Note saved, but the live projection could not be rebuilt just now: "
        "today's projection does not have the change yet, so save it again in a minute"
    )


def test_a_rebuild_that_meets_another_projection_run_is_tried_again_once_it_is_done(season, monkeypatch):
    # The other run may have read the notes before this save: its snapshot would be the morning's
    answers = ["skipped", "success"]
    runs = []

    async def contended(name, **kwargs):
        runs.append((name, kwargs))
        status = answers.pop(0) if answers else "skipped"
        return PipelineResult(status=status, message=status, started_at="2026-11-16T12:00:00",
                              records_processed=7 if status == "success" else 0)

    monkeypatch.setattr(projections, "run_pipeline", contended)
    monkeypatch.setattr(projections, "REBUILD_RETRY_SECONDS", 0)
    res = season.http.put(f"{BASE}/2/note", headers=_AUTH, json={"kind": "role", "minutes": 30, "note": "starting"})
    assert res.status_code == 200 and res.json()["data"]["rebuilt"] is True
    assert runs == [("live_projection", {"options": {"rebuild": True}})] * 2

    # Still held after every try: the note is kept, and the answer says to save it again,
    # since the run holding the lock may store a morning without it
    runs.clear()
    res = season.http.put(f"{BASE}/2/note", headers=_AUTH, json={"kind": "role", "minutes": 30, "note": "starting"})
    assert res.status_code == 200 and res.json()["data"]["rebuilt"] is False
    assert len(runs) == projections.REBUILD_ATTEMPTS
    assert res.json()["message"] == (
        "Note saved, but another projection run was going the whole time: "
        "today's projection may not have it yet, so save it again in a minute"
    )


@pytest.mark.parametrize("pid, extra, status, says", [
    (999, {}, 404, "No player 999"),
    (2, {"depends_on_player_id": 2}, 422, "cannot depend on the player it is about"),
    (2, {"depends_on_player_id": 999}, 422, "No player 999 to depend on"),
    (2, {"review_date": "2026-11-15"}, 422, "review date has already passed"),
    (0, {}, 422, None),
], ids=["nobody", "depends on himself", "no such teammate", "review date gone", "not an id"])
def test_a_note_that_cannot_be_saved_writes_nothing_and_rebuilds_nothing(season, pid, extra, status, says):
    res = season.http.put(f"{BASE}/{pid}/note", headers=_AUTH,
                          json={"kind": "role", "minutes": 30, "note": "why"} | extra)
    assert res.status_code == status and (says is None or says in res.json()["detail"])
    assert season.recorded == [] and season.runs == []


def test_a_note_citing_news_that_is_not_stored_is_refused(season, monkeypatch):
    monkeypatch.setattr(notes, "evidence_for", lambda ids: ([], [8, 9]))
    res = season.http.put(f"{BASE}/2/note", headers=_AUTH,
                          json={"kind": "role", "minutes": 30, "note": "why", "evidence_news_ids": [8, 9]})
    assert res.status_code == 422 and res.json()["detail"] == "No stored news item 8, 9"
    assert season.recorded == [] and season.runs == []
    # And no more than twenty at a time
    many = season.http.put(f"{BASE}/2/note", headers=_AUTH,
                           json={"kind": "role", "minutes": 30, "note": "why", "evidence_news_ids": list(range(21))})
    assert many.status_code == 422


def test_retiring_a_note_withdraws_the_season_row_only_and_rebuilds(season, monkeypatch):
    retired = []
    monkeypatch.setattr(ProjectionAdjustment, "retire",
                        classmethod(lambda cls, pid, season, scope: retired.append((pid, season, scope)) or 1))

    res = season.http.delete(f"{BASE}/2/note", headers=_AUTH)

    assert res.status_code == 200
    body = res.json()
    assert body["message"] == "Note retired and the live projection rebuilt"
    assert body["data"]["note"] is None and body["data"]["rebuilt"] is True
    assert retired == [(2, os.environ["NBA_SEASON"], "season")]
    assert season.runs == [("live_projection", {"options": {"rebuild": True}})]

    monkeypatch.setattr(ProjectionAdjustment, "retire", classmethod(lambda cls, pid, season, scope: 0))
    assert season.http.delete(f"{BASE}/2/note", headers=_AUTH).status_code == 404
    assert len(season.runs) == 1


@pytest.mark.parametrize("status, says", [
    ("server_error", "Note retired, but the live projection could not be rebuilt just now: the note stays retired, "
                     "and today's projection drops it when it is next rebuilt "
                     "(a run of Live Projection from its pipeline page, or tomorrow morning's)"),
    ("skipped", "Note retired, but another projection run was going the whole time: the note stays retired, "
                "and if today's projection still reads it, it drops it when it is next rebuilt "
                "(a run of Live Projection from its pipeline page, or tomorrow morning's)"),
    ("success", "Note retired; the live projection drops it on its next run"),
], ids=["the rebuild failed", "another run the whole time", "nothing stored"])
def test_a_retired_note_whose_rebuild_did_not_happen_is_never_told_to_be_saved_again(
        season, monkeypatch, status, says):
    """A retire is done once the row is marked: retiring it again answers 404, and saving the
    note again would bring it back. What is left is the day's projection, which is rebuilt
    without touching the note."""
    monkeypatch.setattr(ProjectionAdjustment, "retire", classmethod(lambda cls, pid, season, scope: 1))
    monkeypatch.setattr(projections, "REBUILD_RETRY_SECONDS", 0)

    async def not_rebuilt(name, **kwargs):
        return PipelineResult(status=status, message=status, started_at="2026-11-16T12:00:00", records_processed=0,
                              error="boom" if status == "server_error" else None)

    monkeypatch.setattr(projections, "run_pipeline", not_rebuilt)

    res = season.http.delete(f"{BASE}/2/note", headers=_AUTH)

    assert res.status_code == 200 and res.json()["data"]["rebuilt"] is False
    assert res.json()["message"] == says and "save it again" not in says


def test_the_news_route_lists_what_a_note_can_cite(season, monkeypatch):
    asked = []

    def recent(player_id):
        asked.append(player_id)
        return [EvidenceItem(id=8, source="rotowire_rss", kind="injury", headline="Out two weeks",
                             url="https://example.com/8", published_at=datetime(2026, 11, 15, 22, 5))]

    monkeypatch.setattr(notes, "recent_news", recent)
    res = season.http.get(f"{BASE}/2/news", headers=_AUTH)

    assert res.status_code == 200
    body = res.json()
    assert body["message"] == "1 item(s)" and asked == [2]
    assert body["data"] == {"player_id": 2, "items": [{
        "type": "news", "id": 8, "source": "rotowire_rss", "kind": "injury", "headline": "Out two weeks",
        "url": "https://example.com/8", "published_at": "2026-11-15T22:05:00"}]}


# ---- the analyst's morning digest -------------------------------------------------------------


@pytest.fixture
def digest(client, monkeypatch):
    """The digest route with the backend's ledger and the database both scripted."""
    client.month = Month(available=True, enabled=True, spent_micros=1_250_000, cap_micros=40_000_000,
                         read_max_micros=300_000, model="claude-opus-5-5", prompt_version="analyst-1")
    client.built = []

    def build(season, day, month, today):
        client.built.append((season, day, month, today))
        out = AnalystDigest(season=season, as_of=day, days=[d for d in (day,) if d],
                            spend=analyst_digest.spend_of(month))
        if day is not None:
            out.reads.append(DigestRead(
                id=5, player_id=2, name="Vet", team="PHX", as_of=day, read_at=datetime(2026, 11, 16, 11, 5),
                outcome="none", summary="Nothing a box score cannot say.",
                plain=DigestSide(games=60.0, minutes=24.0, points=14.4, points_rank=88, categories_rank=91),
            ))
            out.counts = {"none": 1}
        return out

    monkeypatch.setattr(projections, "analyst_client_from_settings",
                        lambda settings: SimpleNamespace(month=lambda: client.month))
    monkeypatch.setattr(analyst_digest, "build", build)
    monkeypatch.setattr(notes, "today_et", lambda: date(2026, 11, 16))
    return client


def test_the_digest_is_the_morning_asked_for_with_the_month_from_the_backend(digest):
    res = digest.http.get(f"{BASE}/analyst", headers=_AUTH, params={"day": "2026-11-15"})

    assert res.status_code == 200
    body = res.json()
    assert body["status"] == "success" and body["message"] == "1 read(s) on 2026-11-15"
    ((season, day, month, today),) = digest.built
    assert (day, month, today) == (date(2026, 11, 15), digest.month, date(2026, 11, 16)) and season
    data = body["data"]
    assert data["as_of"] == "2026-11-15" and data["in_shadow"] is True and data["counts"] == {"none": 1}
    assert data["spend"] == {"available": True, "enabled": True, "month_spent_usd": 1.25, "month_cap_usd": 40.0,
                             "model": "claude-opus-5-5", "prompt_version": "analyst-1"}
    (read,) = data["reads"]
    assert (read["name"], read["outcome"], read["note"], read["noted"]) == ("Vet", "none", None, None)
    assert read["plain"] == {"games": 60.0, "minutes": 24.0, "points": 14.4, "points_rank": 88,
                             "categories_rank": 91}
    # Reading the digest runs nothing and values nothing
    assert digest.runs == [] and digest.valued == []


def test_the_digest_before_the_first_run_and_without_the_backend(digest):
    digest.month = Month.unavailable("timeout")

    res = digest.http.get(f"{BASE}/analyst", headers=_AUTH)

    assert res.status_code == 200
    body = res.json()
    assert body["message"] == "The analyst has not run yet" and digest.built[0][1] is None
    assert body["data"]["as_of"] is None and body["data"]["reads"] == []
    # The reads would still show without the month
    assert body["data"]["spend"]["available"] is False


def test_the_digest_refuses_a_day_that_is_not_one(digest):
    res = digest.http.get(f"{BASE}/analyst", headers=_AUTH, params={"day": "yesterday"})
    assert res.status_code == 422 and digest.built == []
