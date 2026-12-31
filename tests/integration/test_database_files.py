"""services.checks.database_hardware against Postgres: that it reads a file of its machine for us, and says so when there is none."""

import pytest

from services.checks import database_hardware

pytestmark = pytest.mark.integration


def test_the_database_reads_its_files():
    memory = database_hardware._file("/proc/meminfo")
    assert memory and memory.startswith("MemTotal:")
    assert database_hardware._file("/sys/fs/cgroup/no.such.file") is None
