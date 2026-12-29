"""
services.ops_checks: how many failures of what are an alert, and what a point says. That each is recorded where the thing
happens: the tests of those places (test_pipeline_partial, test_lineup_alerts_auto, tests/api/test_job_reports,
test_health and test_post_game_batch).
"""

from datetime import date

import pytest

from pipelines import PIPELINE_REGISTRY, get_pipelines_by_category
from pipelines.config import PipelineCategory
from services import ops_checks, post_game

pytestmark = pytest.mark.unit

NIGHT = date(2026, 12, 26)


def rule_of(metric, subject, kind="in_a_row"):
    """The rule of this kind that looks at this subject, as the proxy picks it: one that names it, or else the one that names
    nobody."""
    rules = [rule for rule in metric.said["rules"] if rule["kind"] == kind]
    named = [rule for rule in rules if subject in rule.get("subjects", ())]
    (rule,) = named or [rule for rule in rules if "subjects" not in rule]
    return rule


@pytest.mark.parametrize("job, count", [
    ("live-stats", 9), ("live-plays", 18), ("post-game", 3), ("availability", 3), ("scheduled-pickups", 5),
    ("metrics-morning", 3), ("metrics-silence", 3), ("a-job-nobody-listed", 2),
])
def test_how_many_failed_runs_of_a_job_are_an_alert(job, count):
    rule = rule_of(ops_checks.JOB, job)
    assert (rule["count"], rule["level"]) == (count, "critical")


@pytest.mark.parametrize("metric, subject, count, level", [
    (ops_checks.PIPELINE, "daily_rankings", 1, "critical"),
    (ops_checks.PIPELINE, "player_season_stats", 1, "warning"),
    (ops_checks.PIPELINE, "live_game_stats", 10, "warning"),
    (ops_checks.WHOLE, "daily_rankings", 1, "warning"),
    (ops_checks.WHOLE, "news_feed", 3, "warning"),
    (ops_checks.WHOLE, "live_game_stats", 24, "warning"),
])
def test_how_many_runs_of_a_pipeline_are(metric, subject, count, level):
    rule = rule_of(metric, subject)
    assert (rule["count"], rule["level"]) == (count, level)


def test_one_that_runs_all_day_may_not_fail_one_time_in_five_either():
    rule = rule_of(ops_checks.PIPELINE, "news_feed", "often")
    assert (rule["count"], rule["of"], rule["level"]) == (10, 50, "warning")
    assert set(rule["subjects"]) == set(ops_checks.POLLED)     # any other is an alert at its first failure


def test_the_pipelines_with_a_rule_of_their_own_are_pipelines():
    named = {subject for metric in (ops_checks.PIPELINE, ops_checks.WHOLE) for rule in metric.said["rules"]
             for subject in rule.get("subjects", ())}
    assert named <= set(PIPELINE_REGISTRY)


def test_a_pipeline_that_the_night_tries_again_wakes_nobody_at_its_first_failure():
    """The night's own close is what says at once that one never ran. So these are the night's pipelines, and no others."""
    assert set(ops_checks.OF_A_NIGHT) == {cls.config.name for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)}
    assert ops_checks.NIGHT.said["rules"][0]["level"] == "critical"


def test_a_night_says_which_never_ran(measured):
    ops_checks.night_closed(NIGHT, ["team_stats", "daily_matchup_scores"])
    ops_checks.night_closed(NIGHT, [])
    failed, ok = measured("post_game.night")
    assert (failed["outcome"], failed["why"]) == ("failed", "never ran for 2026-12-26: daily_matchup_scores, team_stats")
    assert ok["outcome"] == "ok" and failed["labels"] == ok["labels"] == {"night": "2026-12-26"}


@pytest.mark.parametrize("ran, steps", [("never_ran", ["sent", "incomplete"]), ("success", ["complete"])])
def test_what_a_night_misses_is_sent_before_it_is_closed(monkeypatch, measured, ran, steps):
    """No look comes back to a closed night, so a stop between the two would be the last of it."""
    taken = []
    monkeypatch.setattr(post_game.metrics_client, "flush", lambda timeout: taken.append("sent") or True)
    monkeypatch.setattr(post_game.PipelineBatch, "open", lambda *row, **more: taken.append(row[3]) or row)
    post_game.record_close(NIGHT, {"team_stats": {"status": ran}})
    assert taken == steps and len(measured("post_game.night")) == 1


def test_a_close_that_was_not_stored_is_looked_at_again(monkeypatch, measured):
    """`PipelineBatch.open` answers None when it can't write. Taken for a close, that would leave the night open for good."""
    monkeypatch.setattr(post_game.PipelineBatch, "open", lambda *row, **more: None)
    with pytest.raises(RuntimeError, match="was not stored"):
        post_game.record_close(NIGHT, {"team_stats": {"status": "success"}})


def test_a_finding_opens_stays_and_closes_only_once_it_has_been_quiet(measured):
    """One at the edge of the noise is found one night and not the next: while a night of the two weeks before had it, a night
    without it says nothing, so its alert neither closes nor opens again."""
    ops_checks.model_scored(NIGHT, {"points_high": "Lines ran 1.2 points high"}, set())
    ops_checks.model_scored(NIGHT, {}, {"points_high"})
    ops_checks.model_scored(NIGHT, {}, set())
    high = [(point["outcome"], point.get("why")) for point in measured("model.finding") if point["subject"] == "points_high"]
    assert high == [("failed", "Lines ran 1.2 points high"), ("ok", None)]
    assert {point["subject"] for point in measured("model.finding")} == set(ops_checks.FINDINGS)
    ops_checks.model_scored(NIGHT, {"a_new_one": "Something else"}, set())
    assert ("a_new_one", "failed") in {(point["subject"], point["outcome"]) for point in measured("model.finding")}


def test_two_players_with_one_espn_id(measured):
    clash = {"espn_id": 3904625, "player_id": 1629605, "held_by": 99}
    ops_checks.espn_ids_claimed([clash], "run-1")
    ops_checks.espn_ids_claimed([], "run-2")
    failed, ok = measured("espn_id.clash")
    assert (failed["outcome"], failed["value"], failed["detail"]) == ("failed", 1, {"run": "run-1", "clashes": [clash]})
    assert (ok["outcome"], ok["value"]) == ("ok", 0)
