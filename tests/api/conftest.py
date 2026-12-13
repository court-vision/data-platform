"""Fixtures for the route tests."""

import pytest

from services import events as bus_module


class Bus(list):
    """What the routes wrote to the trigger runner's bus: (call, kind, keys[, due_at]) tuples."""

    def emitted(self, kind: str) -> list[dict]:
        return [keys for call, k, keys, *_ in self if call == "emit" and k == kind]

    def due(self, kind: str) -> list[tuple[dict, object]]:
        """The due times set for `kind`, in order: (keys, due_at)."""
        return [(keys, rest[0]) for call, k, keys, *rest in self if call == "emit_due" and k == kind]

    def cancelled(self, kind: str) -> list[dict]:
        return [keys for call, k, keys, *_ in self if call == "cancel_due" and k == kind]


@pytest.fixture(autouse=True)
def bus():
    """The bus's writes recorded instead of sent: no route test reaches a database through it.

    Its own MonkeyPatch, not the `monkeypatch` fixture: an autouse fixture that
    requests `monkeypatch` changes the teardown order that
    tests/api/test_pipeline_auth.py's module reload depends on.
    """
    written = Bus()
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(bus_module, "emit", lambda kind, keys: written.append(("emit", kind, keys)))
        patch.setattr(
            bus_module, "emit_due", lambda kind, keys, due_at: written.append(("emit_due", kind, keys, due_at))
        )
        patch.setattr(bus_module, "cancel_due", lambda kind, keys: written.append(("cancel_due", kind, keys)))
        yield written
