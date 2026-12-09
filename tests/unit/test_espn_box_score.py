"""ESPN's box score of a finished game, as the box score settlement reads it.

The payloads are ESPN's own for 2026-11-29, cut to what is read: the day's
scoreboard, and the summary of Lakers at Grizzlies, in which Ty Jerome has the
3 turnovers the NBA's season totals count and its game log does not
(pipelines/box_score_settlement.py).
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from pipelines.extractors import espn_box_score
from pipelines.extractors.espn_box_score import (
    ESPN_SCOREBOARD_URL,
    ESPN_SUMMARY_URL,
    ESPNBoxScoreExtractor,
    find_event,
    parse_espn_box_score,
)

pytestmark = pytest.mark.unit

FIXTURES = Path(__file__).parent.parent / "fixtures"
NOV_29 = date(2026, 11, 29)
LAL_MEM = "401910051"
JEROME, LOONEY = 4065733, 3155535


@pytest.fixture(scope="module")
def scoreboard() -> dict:
    return json.loads((FIXTURES / "espn_scoreboard_2026-11-29.json").read_text())


@pytest.fixture(scope="module")
def summary() -> dict:
    return json.loads((FIXTURES / "espn_summary_2026-11-29_lal_mem.json").read_text())


class TestFindEvent:
    def test_a_game_is_found_by_its_two_teams(self, scoreboard):
        assert find_event(scoreboard, {"LAL", "MEM"}) == LAL_MEM
        assert find_event(scoreboard, {"MEM", "LAL"}) == LAL_MEM

    def test_espns_short_forms_are_the_nbas_teams(self, scoreboard):
        """ESPN writes SA, UTAH, NY, NO and GS."""
        assert find_event(scoreboard, {"BOS", "SAS"}) is not None
        assert find_event(scoreboard, {"PHX", "UTA"}) is not None
        assert find_event(scoreboard, {"ATL", "NYK"}) is not None
        assert find_event(scoreboard, {"NOP", "POR"}) is not None
        assert find_event(scoreboard, {"LAC", "GSW"}) is not None

    def test_two_teams_that_did_not_meet_that_day_have_no_event(self, scoreboard):
        assert find_event(scoreboard, {"LAL", "BOS"}) is None
        assert find_event({}, {"LAL", "MEM"}) is None

    def test_a_game_still_being_played_is_not_a_box_score_to_judge_by(self, scoreboard):
        live = json.loads(json.dumps(scoreboard))
        for event in live["events"]:
            event["status"]["type"].update(completed=False, name="STATUS_IN_PROGRESS", state="in")
        assert find_event(live, {"LAL", "MEM"}) is None


class TestParse:
    def test_every_player_who_played_has_his_twelve_numbers(self, summary):
        lines = parse_espn_box_score(summary)
        assert len(lines) == 21
        assert all(len(line) == 12 for line in lines.values())

    def test_ty_jerome_has_the_turnover_the_game_log_lacks(self, summary):
        assert parse_espn_box_score(summary)[JEROME] == {
            "pts": 11, "reb": 3, "ast": 4, "stl": 0, "blk": 0, "tov": 3,
            "fgm": 4, "fga": 15, "fg3m": 1, "fg3a": 7, "ftm": 2, "fta": 2,
        }

    def test_a_player_who_did_not_play_has_no_line(self, summary):
        assert LOONEY not in parse_espn_box_score(summary)

    def test_a_line_that_cannot_be_read_whole_is_left_out(self, summary):
        """Better no box score for him than one with a number guessed."""
        broken = json.loads(json.dumps(summary))
        for team in broken["boxscore"]["players"]:
            for entry in team["statistics"][0]["athletes"]:
                if entry["athlete"]["id"] == str(JEROME):
                    entry["stats"][2] = "--"
        lines = parse_espn_box_score(broken)
        assert JEROME not in lines and len(lines) == 20

    def test_a_summary_without_a_box_score_has_no_lines(self):
        assert parse_espn_box_score({}) == {}
        assert parse_espn_box_score({"boxscore": {"teams": []}}) == {}


class _Answer:
    def __init__(self, payload: dict):
        self._payload = payload
        self.content = json.dumps(payload).encode()

    def raise_for_status(self):
        pass

    def json(self):
        return self._payload


@pytest.fixture
def requests_made(monkeypatch, scoreboard, summary):
    calls = []

    def fake_get(url, **kwargs):
        calls.append((url, kwargs))
        return _Answer(scoreboard if url == ESPN_SCOREBOARD_URL else summary)

    monkeypatch.setattr(espn_box_score.requests, "get", fake_get)
    return calls


class TestExtractor:
    def test_a_box_score_is_the_days_scoreboard_then_the_games_summary(self, requests_made):
        lines = ESPNBoxScoreExtractor().box_score(NOV_29, {"LAL", "MEM"})

        assert lines[JEROME]["tov"] == 3
        assert [(url, kwargs["params"]) for url, kwargs in requests_made] == [
            (ESPN_SCOREBOARD_URL, {"dates": "20261129"}),
            (ESPN_SUMMARY_URL, {"event": LAL_MEM}),
        ]

    def test_a_days_scoreboard_is_read_once_in_a_pass(self, requests_made):
        extractor = ESPNBoxScoreExtractor()
        extractor.box_score(NOV_29, {"LAL", "MEM"})
        extractor.box_score(NOV_29, {"BOS", "SAS"})
        assert [url for url, _ in requests_made].count(ESPN_SCOREBOARD_URL) == 1

    def test_a_game_espn_does_not_list_asks_for_no_summary(self, requests_made):
        assert ESPNBoxScoreExtractor().box_score(NOV_29, {"LAL", "BOS"}) is None
        assert [url for url, _ in requests_made] == [ESPN_SCOREBOARD_URL]

    def test_both_calls_take_the_proxy_the_injury_list_takes(self, monkeypatch, requests_made):
        """ESPN has answered the service's cloud egress with 403 since 2026-12-02."""
        from core.settings import settings

        monkeypatch.setattr(settings, "nba_api_proxy_url", "http://user:pass@proxy.test:8000")
        monkeypatch.setattr(settings, "espn_injuries_via_proxy", True)
        ESPNBoxScoreExtractor().box_score(NOV_29, {"LAL", "MEM"}, timeout=7)

        proxy = {"http": "http://user:pass@proxy.test:8000", "https": "http://user:pass@proxy.test:8000"}
        assert [(kwargs["proxies"], kwargs["timeout"]) for _, kwargs in requests_made] == [(proxy, 7), (proxy, 7)]

    def test_a_request_that_fails_is_the_callers_to_handle(self, monkeypatch):
        """One attempt: the settlement asks again the next night."""
        def refused(url, **kwargs):
            raise espn_box_score.requests.exceptions.ConnectionError("403 from the proxy")

        monkeypatch.setattr(espn_box_score.requests, "get", refused)
        with pytest.raises(espn_box_score.requests.exceptions.ConnectionError):
            ESPNBoxScoreExtractor().box_score(NOV_29, {"LAL", "MEM"})
