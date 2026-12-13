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

    def emit_due(self, kind: str, keys: dict, due_at) -> bool:
        """Recorded; False (not written) for a kind a test put in `unwritable`."""
        if kind in self.unwritable:
            return False
        self.append(("emit_due", kind, keys, due_at))
        return True

    def emit_once(self, kind: str, keys: dict) -> bool:
        """ops.events as emit_once reads it: what a test put there (`on_bus`) and what was emitted."""
        if (kind, keys) in self.on_bus or keys in self.emitted(kind):
            return False
        self.append(("emit", kind, keys))
        return True


@pytest.fixture(autouse=True)
def bus():
    """The bus's writes recorded instead of sent: no route test reaches a database through it.

    Its own MonkeyPatch, not the `monkeypatch` fixture: an autouse fixture that
    requests `monkeypatch` changes the teardown order that
    tests/api/test_pipeline_auth.py's module reload depends on.
    """
    written = Bus()
    written.on_bus = []   # (kind, keys) already on the bus before the test, for emit_once
    written.unwritable = set()   # kinds whose due times fail to write
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(bus_module, "emit", lambda kind, keys: written.append(("emit", kind, keys)))
        patch.setattr(bus_module, "emit_once", written.emit_once)
        patch.setattr(bus_module, "emit_due", written.emit_due)
        patch.setattr(bus_module, "cancel_due", lambda kind, keys: written.append(("cancel_due", kind, keys)))
        yield written
