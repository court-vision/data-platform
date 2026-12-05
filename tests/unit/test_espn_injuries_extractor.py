"""
The ESPN injuries extractor's parser against a real payload (fetched
2026-10-15, preseason; trimmed of logos and extra links), then fed through the
availability resolver.
"""

import json
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from pipelines.extractors.espn_injuries import nba_tricode, parse_espn_injuries
from pipelines.transformers.availability import GameContext, Report, resolve

pytestmark = pytest.mark.unit

PAYLOAD = json.loads(
    (Path(__file__).resolve().parents[1] / "fixtures" / "espn_injuries_2026-10-15.json").read_text()
)


@pytest.fixture(scope="module")
def parsed():
    return parse_espn_injuries(PAYLOAD)


def by_name(entries, name):
    return next(e for e in entries if e.name == name)


def test_every_entry_parses(parsed):
    entries, skipped = parsed
    assert (len(entries), skipped) == (135, 0)
    assert {e.status for e in entries} == {"out", "day_to_day"}
    assert sum(e.status == "out" for e in entries) == 22


def test_a_day_to_day_entry(parsed):
    gilbert = by_name(parsed[0], "Keshon Gilbert")
    assert (gilbert.espn_id, gilbert.team, gilbert.status, gilbert.fantasy_status) == (4585618, "ATL", "day_to_day", "GTD")
    assert (gilbert.reason, gilbert.expected_return) == ("Knee", date(2026, 10, 16))
    assert gilbert.source_time == datetime(2026, 10, 12, 21, 36, tzinfo=timezone.utc)
    assert gilbert.detail.startswith("Gilbert (knee) won't play in Monday's preseason game")


def test_teams_are_nba_tricodes(parsed):
    teams = {e.team for e in parsed[0]}
    assert {"GSW", "NOP", "NYK", "SAS", "UTA", "WAS"} <= teams
    assert not teams & {"GS", "NO", "NY", "SA", "UTAH", "WSH"}
    assert nba_tricode("LAL") == "LAL" and nba_tricode(None) is None


def test_out_for_season_is_out_with_a_far_return_date(parsed):
    ofs = [e for e in parsed[0] if e.fantasy_status == "OFS"]
    assert len(ofs) == 2 and all(e.status == "out" and e.expected_return == date(2027, 7, 1) for e in ofs)


def test_an_entry_names_its_player_by_id_or_name_and_keeps_a_status_it_cannot_read():
    """Only an entry naming nobody is skipped; an unknown status word is kept as None,
    because the player is still listed (the pipeline's drop-off rule needs that)."""
    payload = {"injuries": [{"injuries": [
        {"id": "1", "status": "Day-To-Day", "athlete": {"displayName": "No Id", "links": []}},
        {"id": "2", "status": "Suspended", "athlete": {"links": [{"href": "https://www.espn.com/nba/player/_/id/9/x"}]}},
        {"id": "3", "status": "Out", "athlete": {"headshot": {"href": "https://a.espncdn.com/i/headshots/nba/players/full/77.png"}}},
        {"id": "4", "status": "Out", "athlete": {}},
    ]}]}
    entries, skipped = parse_espn_injuries(payload)
    assert [(e.espn_id, e.name, e.status, e.espn_status) for e in entries] == [
        (None, "No Id", "day_to_day", "Day-To-Day"), (9, "", None, "Suspended"), (77, "", "out", "Out")]
    assert skipped == 1


def test_the_monday_blurb_makes_gilbert_out_for_monday_only(parsed):
    """Day-To-Day plus "won't play in Monday's ... game" -> out on Monday 10/12, day-to-day on Friday."""
    g = by_name(parsed[0], "Keshon Gilbert")
    report = Report(source="espn_injuries", status=g.status, observed_at=g.source_time, source_time=g.source_time,
                    reason=g.reason, detail=g.detail, expected_return=g.expected_return)
    assert resolve([report], GameContext(game_date=date(2026, 10, 12))).verdict == "out"
    assert resolve([report], GameContext(game_date=date(2026, 10, 16))).verdict == "day_to_day"


def test_the_towns_blurb_recaps_monday_and_rules_him_out_for_tuesday_only(parsed):
    """"...in Monday's 122-104 preseason loss to Minnesota. He won't play Tuesday against Toronto"
    written Monday night: day-to-day for Monday's game (he played it), out for Tuesday's."""
    t = by_name(parsed[0], "Karl-Anthony Towns")
    report = Report(source="espn_injuries", status=t.status, observed_at=t.source_time, source_time=t.source_time,
                    reason=t.reason, detail=t.detail, expected_return=t.expected_return)
    monday = GameContext(game_date=date(2026, 10, 12), day_words=("Minnesota", "Timberwolves"))
    tuesday = GameContext(game_date=date(2026, 10, 13), day_words=("Toronto", "Raptors"))
    assert resolve([report], monday).verdict == "day_to_day"
    assert resolve([report], tuesday).verdict == "out"


# ---- fetching through the proxy ---------------------------------------------------------

class _Answer:
    status_code = 200
    headers: dict = {}

    def raise_for_status(self):
        pass

    def json(self):
        return {"injuries": []}


def _capture_get(monkeypatch):
    import pipelines.extractors.espn_injuries as espn_injuries

    calls = []

    def fake_get(url, **kwargs):
        calls.append(kwargs)
        return _Answer()

    monkeypatch.setattr(espn_injuries.requests, "get", fake_get)
    return calls


def test_the_list_goes_through_the_proxy_when_one_is_set(monkeypatch):
    """ESPN answers the service's cloud egress with 403 (since 2026-12-02), so the list takes the NBA calls' proxy."""
    from core.settings import settings
    from pipelines.extractors.espn_injuries import ESPNInjuriesExtractor

    monkeypatch.setattr(settings, "nba_api_proxy_url", "http://user:pass@proxy.test:8000")
    monkeypatch.setattr(settings, "espn_injuries_via_proxy", True)
    calls = _capture_get(monkeypatch)
    ESPNInjuriesExtractor().fetch()
    assert calls[0]["proxies"] == {"http": "http://user:pass@proxy.test:8000",
                                   "https": "http://user:pass@proxy.test:8000"}


@pytest.mark.parametrize("proxy_url, via_proxy", [(None, True), ("http://proxy.test:8000", False)])
def test_the_list_goes_direct_without_a_proxy_or_when_turned_off(monkeypatch, proxy_url, via_proxy):
    from core.settings import settings
    from pipelines.extractors.espn_injuries import ESPNInjuriesExtractor

    monkeypatch.setattr(settings, "nba_api_proxy_url", proxy_url)
    monkeypatch.setattr(settings, "espn_injuries_via_proxy", via_proxy)
    calls = _capture_get(monkeypatch)
    ESPNInjuriesExtractor().fetch()
    assert calls[0]["proxies"] is None
