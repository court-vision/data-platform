"""
services.database_hardware: what Postgres's container takes, from the files that the database reads for us. How the files are
read into numbers is the metrics client's to test.
"""

from datetime import datetime, timedelta, timezone

import pytest
from metrics_client import client, recording
from metrics_client.container import Container
from peewee import ProgrammingError

from services import database_hardware

pytestmark = pytest.mark.unit

NOON = datetime(2026, 12, 28, 12, tzinfo=timezone.utc)


@pytest.fixture
def database(monkeypatch):
    """Its files, and the time."""
    files, clock = {"/sys/fs/cgroup/cpu.stat": "usage_usec 60000000\n", "/sys/fs/cgroup/memory.current": "688000000\n"}, [NOON]
    monkeypatch.setattr(client, "sends", lambda: True)
    monkeypatch.setattr(database_hardware, "_postgres", Container(files.get, lambda: clock[0]))
    return files, clock


def test_what_it_takes_once_in_five_minutes(database):
    files, clock = database
    with recording() as points:
        database_hardware.look()
        clock[0] += timedelta(minutes=5)
        files["/sys/fs/cgroup/cpu.stat"] = "usage_usec 90000000\n"
        database_hardware.look()
        database_hardware.look()
    assert [(point["metric"], point.get("value")) for point in points] == [
        ("database.memory", 688), ("database.memory", 688), ("database.cpu", pytest.approx(10))]


def test_two_processes_count_once(database, monkeypatch):
    files, clock = database
    with recording() as points:
        database_hardware.look()
        monkeypatch.setattr(database_hardware, "_postgres", Container(files.get, lambda: clock[0] + timedelta(seconds=40)))
        database_hardware.look()
    assert len(points) == 2 and points[0]["id"] == points[1]["id"]


def test_a_user_who_may_not_read_them_costs_nothing(monkeypatch):
    def refused(path):
        raise ProgrammingError("permission denied for function pg_read_file")

    monkeypatch.setattr(client, "sends", lambda: True)
    monkeypatch.setattr(database_hardware, "_postgres", Container(refused))
    with recording() as points:
        database_hardware.look()
    assert points == []
