"""
gates.look_at_night: one look at a post-game night, as a pure decision.

The night is looked at when something happens (live stats calls every game
final, a batch ends) and when it comes due; each look says what runs now, what
waits and until when, and what is settled. These are the rules the post-game
route follows, with the clock and the run table handed in.
"""

import dataclasses
from datetime import date, datetime, time, timedelta

import pytest
import pytz

from services.facts.gates import (
    GateDecision,
    NightPipeline,
    earliest_run_at,
    espn_fallback_at,
    look_at_night,
    tonight_since,
)

UTC = pytz.utc
NIGHT = date(2026, 3, 4)
FALLBACK = espn_fallback_at(NIGHT)                       # 02:30 CST on the 5th
TWO_CENTRAL = earliest_run_at(NIGHT, time(2, 0))         # 02:00 CST on the 5th


def at(hhmm: str, day: int = 5) -> datetime:
    """A UTC moment on March `day`."""
    h, m = map(int, hhmm.split(":"))
    return UTC.localize(datetime(2026, 3, day, h, m))


def night(**overrides) -> list[NightPipeline]:
    """The post-game pipelines' shape: a game log, what reads it, the 02:00 CST snapshot chain."""
    pipelines = {
        "player_game_stats": NightPipeline("player_game_stats"),
        "player_season_stats": NightPipeline("player_season_stats", depends_on=("player_game_stats",)),
        "game_schedule": NightPipeline("game_schedule"),
        "daily_matchup_scores": NightPipeline("daily_matchup_scores", not_before=TWO_CENTRAL),
        "lineup_snapshots": NightPipeline(
            "lineup_snapshots", depends_on=("daily_matchup_scores",), not_before=TWO_CENTRAL
        ),
        "move_ledger": NightPipeline("move_ledger", depends_on=("player_game_stats", "lineup_snapshots")),
    }
    for name, fields in overrides.items():
        pipelines[name] = dataclasses.replace(pipelines[name], **fields)
    return list(pipelines.values())


@pytest.mark.unit
class TestTheNightsClock:
    def test_tonight_counts_from_the_last_tip(self):
        # 22:00 ET on the 4th is 03:00Z on the 5th, naive (the run table's frame).
        assert tonight_since(NIGHT, time(22, 0)) == datetime(2026, 3, 5, 3, 0)

    def test_a_time_gate_is_the_morning_after_the_night(self):
        """23:45 CST on the night itself is not past 02:00 CST (the 2026-12-12 bug)."""
        assert TWO_CENTRAL == pytz.timezone("US/Central").localize(datetime(2026, 3, 5, 2, 0))
        assert at("05:45") < TWO_CENTRAL   # 23:45 CST on the 4th

    def test_the_gate_on_the_spring_forward_morning(self):
        # The night of 2026-03-07: clocks go forward at 2 AM on the 8th, so 02:00 does not
        # exist; it is taken as 02:00 CST, which is 03:00 CDT (08:00Z).
        assert earliest_run_at(date(2026, 3, 7), time(2, 0)).astimezone(UTC) == at("08:00", 8)

    def test_the_gate_follows_daylight_saving(self):
        # The night after: 02:00 CDT on the 9th is 07:00Z, an hour earlier in UTC than in winter.
        assert earliest_run_at(date(2026, 3, 8), time(2, 0)).astimezone(UTC) == at("07:00", 9)


@pytest.mark.unit
class TestALook:
    def test_after_the_games_the_stats_run_and_the_snapshot_waits_for_two_central(self):
        look = look_at_night(night(), at("05:50"), FALLBACK)

        assert look.run == ("player_game_stats", "player_season_stats", "game_schedule")
        assert look.waits == {"daily_matchup_scores": TWO_CENTRAL, "lineup_snapshots": TWO_CENTRAL}
        assert look.decisions["move_ledger"]["reason"] == "waiting_on_dependencies"
        assert look.decisions["move_ledger"]["unmet"] == ["lineup_snapshots"]
        assert look.next_at(at("09:31")) == TWO_CENTRAL
        assert look.time_gated == ["daily_matchup_scores", "lineup_snapshots"]
        assert not look.complete

    def test_a_dependency_in_the_same_batch_is_enough(self):
        look = look_at_night(night(), at("05:50"), FALLBACK)
        assert "player_season_stats" in look.run   # behind player_game_stats, in the same batch

    def test_a_failed_run_waits_fifteen_minutes_from_its_start_and_holds_its_dependents(self):
        failed = at("05:50")
        look = look_at_night(night(player_game_stats={"failed_at": failed}), at("05:55"), FALLBACK)

        assert look.waits["player_game_stats"] == at("06:05")
        assert look.decisions["player_game_stats"]["reason"] == "retry_after_failure"
        assert look.decisions["player_season_stats"]["reason"] == "waiting_on_dependencies"
        assert "player_season_stats" not in look.waits
        assert look.run == ("game_schedule",)

    def test_a_failed_run_whose_retry_has_come_round_runs(self):
        look = look_at_night(night(player_game_stats={"failed_at": at("05:50")}), at("06:05"), FALLBACK)
        assert look.run[0] == "player_game_stats"

    def test_one_already_running_is_looked_at_again_in_fifteen_minutes(self):
        look = look_at_night(night(game_schedule={"running": True}), at("05:50"), FALLBACK)
        assert look.waits["game_schedule"] == at("06:05")
        assert look.decisions["game_schedule"]["reason"] == "already_running"

    def test_what_ran_tonight_is_settled(self):
        ran = {name: {"succeeded": True} for name in ("player_game_stats", "player_season_stats", "game_schedule")}
        look = look_at_night(night(**ran), at("06:20"), FALLBACK)

        assert look.run == ()
        assert {"player_game_stats", "player_season_stats", "game_schedule"} <= look.settled
        assert look.decisions["player_game_stats"] == {"decision": "skip", "reason": "already_ran"}


def gated(reason: str, run: bool = False, **fields) -> dict:
    """The snapshot chain past its time gate, with its ESPN gate answering `reason`."""
    done = {name: {"succeeded": True} for name in ("player_game_stats", "player_season_stats", "game_schedule")}
    return {**done, "daily_matchup_scores": {"espn_gate": GateDecision(run, reason, {"espn_period": 55}), **fields}}


@pytest.mark.unit
class TestTheEspnGate:
    def test_espn_advanced_runs_the_whole_chain_in_one_batch(self):
        look = look_at_night(night(**gated("period_advanced", run=True)), at("08:00"), FALLBACK)

        assert look.run == ("daily_matchup_scores", "lineup_snapshots", "move_ledger")
        assert look.decisions["daily_matchup_scores"] == {
            "decision": "run", "reason": "period_advanced", "espn": {"espn_period": 55}
        }

    @pytest.mark.parametrize("reason", ["period_unchanged", "espn_unavailable_waiting"])
    def test_espn_not_landed_is_looked_at_again_no_later_than_the_fallback(self, reason):
        early = look_at_night(night(**gated(reason)), at("08:00"), FALLBACK)
        late = look_at_night(night(**gated(reason)), at("08:20"), FALLBACK)

        assert early.waits["daily_matchup_scores"] == at("08:15")
        assert late.waits["daily_matchup_scores"] == FALLBACK
        assert late.decisions["lineup_snapshots"]["reason"] == "waiting_on_dependencies"

    def test_a_run_on_tonights_batch_settles_it(self):
        """The night is ESPN's period 54; its batch moved ESPN to 55, and every team stored 55."""
        look = look_at_night(
            night(**gated("period_unchanged_already_ran", succeeded=True),
                  lineup_snapshots={"succeeded": True}, move_ledger={"succeeded": True}),
            at("08:05"), FALLBACK, night_period=54,
        )
        assert look.complete
        assert look.decisions["daily_matchup_scores"]["reason"] == "period_unchanged_already_ran"

    @pytest.mark.parametrize("when", ["08:05", "08:45"])
    def test_a_run_before_tonights_batch_is_watched_until_the_close(self, when):
        """The night is period 55 and ESPN is still on 55: the run caught up on a missed
        night (stored 54, ESPN 55, tonight's 56 still to come) before the fallback, or ran
        on the fallback on the old period. A period that advances later runs it again."""
        look = look_at_night(
            night(**gated("period_unchanged_already_ran", succeeded=True),
                  lineup_snapshots={"succeeded": True}, move_ledger={"succeeded": True}),
            at(when), FALLBACK, night_period=55,
        )
        assert look.waits == {"daily_matchup_scores": at(when) + timedelta(minutes=15)}
        assert look.decisions["daily_matchup_scores"]["reason"] == "period_unchanged_already_ran"
        assert not look.complete

    def test_a_night_with_no_known_period_is_watched_until_the_close(self):
        look = look_at_night(
            night(**gated("period_unchanged_already_ran", succeeded=True)), at("08:05"), FALLBACK
        )
        assert look.waits["daily_matchup_scores"] == at("08:20")

    def test_espn_unavailable_after_a_run_is_watched_too(self):
        unread = {**gated("espn_unavailable_already_ran", succeeded=True)}
        unread["daily_matchup_scores"] = {
            **unread["daily_matchup_scores"],
            "espn_gate": GateDecision(False, "espn_unavailable_already_ran", {"espn_period": None}),
        }
        look = look_at_night(night(**unread), at("08:05"), FALLBACK, night_period=54)
        assert look.waits["daily_matchup_scores"] == at("08:20")

    def test_a_rerun_while_a_team_is_behind_keeps_the_old_pace(self):
        """ESPN's period moved but one team's totals were not in: the run wrote the
        others and succeeded, and the gate still says a team is behind. The batch's
        end looks at once; the retry waits until 15 minutes after the run started."""
        look = look_at_night(
            night(**gated("period_advanced", run=True, succeeded=True, last_started_at=at("08:00")),
                  lineup_snapshots={"succeeded": True}, move_ledger={"succeeded": True}),
            at("08:03"), FALLBACK,
        )
        assert look.run == ()
        assert look.waits == {"daily_matchup_scores": at("08:15")}
        assert look.decisions["daily_matchup_scores"]["reason"] == "retry_pacing"

        later = look_at_night(
            night(**gated("period_advanced", run=True, succeeded=True, last_started_at=at("08:00")),
                  lineup_snapshots={"succeeded": True}, move_ledger={"succeeded": True}),
            at("08:15"), FALLBACK,
        )
        assert later.run == ("daily_matchup_scores",)

    def test_the_first_run_of_the_night_is_not_held(self):
        look = look_at_night(night(**gated("period_advanced", run=True)), at("08:00"), FALLBACK)
        assert "daily_matchup_scores" in look.run

    def test_a_gate_that_gave_up_is_settled_and_its_dependents_wait_for_the_close(self):
        look = look_at_night(night(**gated("attempts_exhausted")), at("09:00"), FALLBACK)

        assert "daily_matchup_scores" in look.settled
        assert look.waits == {} and look.run == ()
        assert not look.complete
        assert look.next_at(at("09:31")) == at("09:31")   # the sweep says what never ran

    def test_an_espn_retry_after_a_failure_waits_like_any_other(self):
        look = look_at_night(
            night(**gated("period_advanced", run=True, failed_at=at("07:55"))), at("08:00"), FALLBACK
        )
        assert look.waits["daily_matchup_scores"] == at("08:10")


@pytest.mark.unit
def test_a_wait_is_never_in_the_past():
    """A gate whose time has just gone by is looked at again in a minute, not at once in a loop."""
    now = at("05:49") + timedelta(seconds=45)
    # The raw retry (05:50) is 15 s away: the floor moves it to a minute from now.
    look = look_at_night(night(game_schedule={"failed_at": at("05:35")}), now, FALLBACK)
    assert look.waits["game_schedule"] == now + timedelta(minutes=1)
    assert all(when > now for when in look.waits.values())
    assert now + timedelta(minutes=1) <= min(look.waits.values())
