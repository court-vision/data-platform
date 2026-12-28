"""
The replay's local copy (scripts/pull_replay_db.py): which databases it may write to, what it
reads once, and how a stored morning is kept with what it was built from.
"""

from __future__ import annotations

from datetime import date

import pytest
from psycopg2.extensions import parse_dsn

from scripts.pull_replay_db import INPUTS, Part, morning, on_this_machine, plan

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("url", (
    "postgresql://localhost/cv_replay",
    "postgresql://cv:cv@127.0.0.1:5432/cv_replay",
    "postgresql://[::1]/cv_replay",
    "postgresql:///cv_replay",
    "postgresql:///cv_replay?host=/var/run/postgresql",
    "postgresql://localhost/cv_replay?hostaddr=127.0.0.1",
))
def test_a_database_on_this_machine_may_be_written(url):
    assert on_this_machine(parse_dsn(url))


@pytest.mark.parametrize("url", (
    "postgresql://db.example.com/cv_replay",
    "postgresql:///cv_replay?host=db.example.com",                  # no host before the path
    "postgresql://localhost/cv_replay?hostaddr=203.0.113.7",        # the address wins over the name
    "postgresql://localhost,db.example.com/cv_replay",              # the second is tried when the first is down
    "postgresql:///cv_replay?host=/var/run/postgresql,db.example.com",
    "postgresql://localhost/cv_replay?hostaddr=127.0.0.1,203.0.113.7",
))
def test_a_database_elsewhere_is_refused_however_it_is_named(url):
    assert not on_this_machine(parse_dsn(url))


def test_only_a_season_that_is_over_is_read_once():
    def once(today: date) -> dict[tuple[str, str], bool]:
        return {(table, str(where[0][2])): whole for table, where, whole in plan(2025, 2026, today) if where}

    opening = once(date(2026, 12, 23))
    assert opening["nba.games", "2025-26"] and not opening["nba.games", "2026-27"]
    # a season's last nights are not lost for having been read while it was played
    assert not once(date(2026, 6, 1))["nba.games", "2025-26"]


def test_every_seasons_totals_come_whichever_are_replayed():
    history = [where[0][2] for table, where, _ in plan(2024, 2026, date(2026, 12, 23)) if table == "nba.player_history"]
    assert (history[0], history[-1], len(history)) == ("2012-13", "2025-26", 14)


STORED = [("source", "=", "cv_live")]


class _Remote:
    """Two tables answered one after the other: `built[n]` is the run each one's n-th answer is of."""

    def __init__(self, inputs: list, rows: list) -> None:
        self._runs = {"nba.morning_inputs": inputs, "nba.player_projections": rows}

    def read(self, table, where):
        run = self._runs[table].pop(0) if len(self._runs[table]) > 1 else self._runs[table][0]
        return Part(table, where, {"pipeline_run_id": "uuid"}, [[run]] if run else [])


def test_a_morning_built_again_between_the_two_calls_is_read_again():
    rows, inputs = morning(_Remote(["first", "second"], ["second"]).read, STORED, [])
    assert (rows.rows, inputs.rows) == ([["second"]], [["second"]])


def test_rows_never_come_with_what_another_run_built_from():
    rows, inputs = morning(_Remote(["first"], ["second"]).read, STORED, [])
    assert rows.rows == [["second"]] and inputs is None         # not "it has none": it is asked again


def test_a_route_that_does_not_know_the_inputs_leaves_the_rows_alone():
    remote = _Remote([None], ["only"])
    rows, inputs = morning(lambda table, where: None if table == INPUTS else remote.read(table, where), STORED, [])
    assert rows.rows == [["only"]] and inputs is None


def test_a_morning_from_before_the_inputs_were_kept_comes_with_none():
    rows, inputs = morning(_Remote([None], ["only"]).read, STORED, [])
    assert (rows.rows, inputs.rows) == ([["only"]], [])
