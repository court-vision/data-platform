"""The two routes by which gofer's clock asks for a reading: of this service's own container, and of Postgres's."""

import pytest
from fastapi.testclient import TestClient
from metrics_client import hardware, recording
from metrics_client.hardware import Container
from peewee import OperationalError

import main
import main_public
from services.checks import database_hardware

pytestmark = pytest.mark.api

ROUTES = ["/hardware", "/hardware/database"]
FILES = {"/sys/fs/cgroup/cpu.stat": "usage_usec 60000000\n", "/sys/fs/cgroup/memory.current": "688000000\n"}
TOKEN = {"Authorization": "Bearer the-token"}


@pytest.fixture(autouse=True)
def both(monkeypatch):
    monkeypatch.setattr(hardware, "_own", Container(FILES.get))
    monkeypatch.setattr(database_hardware, "_postgres", Container(FILES.get))


@pytest.fixture
def started(monkeypatch):
    """As after `metrics_client.start`, with nowhere to send to."""
    monkeypatch.setattr("metrics_client.asgi.token_is", lambda said: said == "the-token")


@pytest.mark.parametrize("route, metric", zip(ROUTES, ["service.memory", "database.memory"]))
def test_a_reading_each_time_it_is_asked(started, route, metric):
    with recording() as points:
        answer = TestClient(main.app).post(route, headers=TOKEN)
    assert answer.status_code == 204
    assert [(point["metric"], point["value"]) for point in points] == [(metric, 688)]      # and nothing of the request itself


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer another"}])
def test_only_for_who_has_the_token(started, route, headers):
    with recording() as points:
        assert TestClient(main.app).post(route, headers=headers).status_code == 401
    assert points == []


def test_the_clock_hears_that_the_database_cant_be_asked(started, monkeypatch):
    def down(path):
        raise OperationalError("no connection")

    monkeypatch.setattr(database_hardware, "_postgres", Container(down))
    assert TestClient(main.app, raise_server_exceptions=False).post("/hardware/database", headers=TOKEN).status_code >= 500


@pytest.mark.parametrize("route", ROUTES)
def test_not_on_the_public_port(started, route):
    assert TestClient(main_public.app).post(route, headers=TOKEN).status_code in (404, 405)
