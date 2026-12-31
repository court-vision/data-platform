"""
services.checks.database_hardware: what Postgres's container takes, from the files that the database reads for us. How the files are
read into numbers is the metrics client's to test.
"""

from datetime import datetime, timedelta, timezone

import pytest
from metrics_client import recording
from metrics_client.hardware import Container
from peewee import ProgrammingError

from services.checks import database_hardware

pytestmark = pytest.mark.unit


def test_what_it_takes_and_the_processor_since_the_look_before(monkeypatch):
    files = {"/sys/fs/cgroup/cpu.stat": "usage_usec 60000000\n", "/sys/fs/cgroup/memory.current": "688000000\n"}
    clock = [datetime(2026, 12, 28, 12, tzinfo=timezone.utc)]
    monkeypatch.setattr(database_hardware, "_postgres", Container(files.get, lambda: clock[0]))
    with recording() as points:
        database_hardware.look()
        clock[0] += timedelta(minutes=5)
        files["/sys/fs/cgroup/cpu.stat"] = "usage_usec 90000000\n"
        database_hardware.look()
    assert [(point["metric"], point.get("value")) for point in points] == [
        ("database.memory", 688), ("database.memory", 688), ("database.cpu", pytest.approx(10))]


def test_a_user_who_may_not_read_them_is_said_to_who_asked(monkeypatch):
    def refused(path):
        raise ProgrammingError("permission denied for function machine_file")

    monkeypatch.setattr(database_hardware, "_postgres", Container(refused))
    with recording() as points, pytest.raises(ProgrammingError):
        database_hardware.look()
    assert points == []
