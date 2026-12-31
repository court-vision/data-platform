"""The notification service in this repository's tests: the real client, whose service keeps what it was asked to send."""

from __future__ import annotations

from pydantic import TypeAdapter
from typestry import notifier

from services.clients.notifier import Notifier
from services.clients.service_client import NoAnswer

NOTIFICATION = TypeAdapter(notifier.Notification)


class FakeNotifier(Notifier):
    """`sent` has each message as the service would read it. One that it couldn't read raises."""

    def __init__(self, succeed: bool = True, muted: bool = False):
        super().__init__("http://notifier.railway.internal:8084", "notifier-secret")
        self.succeed = succeed
        self.muted = muted          # the user picked Off for the alert's kind
        self.sent: list[notifier.Notification] = []

    def _once(self, message: notifier.Notification) -> notifier.Sent:
        self.sent.append(NOTIFICATION.validate_python(message, strict=True))
        if not self.succeed:
            raise NoAnswer("resend down")
        return {"devices": 0 if self.muted else 1, "email": False, "off": self.muted}
