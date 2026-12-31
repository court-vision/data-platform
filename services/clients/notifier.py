"""
The notification service (`notifier`, in the repo gofer), which sends every push and email. This service says who a message
is for and what it says; the other finds the devices, the address and the user's own pick of how to hear it.

`alert` is for a user, about one of their teams (its words are cv_core.notifications); the app's owners have services/clients/owners.py.
"""

from __future__ import annotations

import time
from typing import Optional

import requests  # noqa: TID251 the notifier's client
from typestry import notifier

from core.settings import settings
from cv_core.logging import get_correlation_id
from cv_core.notifications import Alert, NotificationResult
from services.clients.service_client import NoAnswer, ServiceClient

SERVICE = "data-platform/"      # starts every key: all who use the notification service share them
TIMEOUT_SECONDS = 40.0          # it takes 35 at its slowest
# Before each further try, when it couldn't be reached or couldn't send: it leaves trying again to whoever asks. The same key
# arrives once, so a try too many reaches nobody twice
PAUSES_SECONDS = (1.0, 3.0)
WORTH_ANOTHER_TRY = (502, 503, 504)


class Notifier(ServiceClient):
    """Asks for one notification at a time."""

    log_name = "notifier"

    def send(self, message: notifier.Notification) -> notifier.Sent:
        """What went out. Raises `NoAnswer`."""
        for pause in PAUSES_SECONDS:
            try:
                return self._once(message)
            except NoAnswer as none:
                if none.status_code not in WORTH_ANOTHER_TRY and not isinstance(none.__cause__, requests.ConnectionError):
                    raise
                self._log.info("notifier_asked_again", key=message["key"], reason=none.reason, after_seconds=pause)
            time.sleep(pause)  # noqa: TID251 before asking the notifier again
        return self._once(message)

    def _once(self, message: notifier.Notification) -> notifier.Sent:
        return self.ask(notifier.SEND, message, TIMEOUT_SECONDS, get_correlation_id())

    def alert(self, user_id: int, key: str, alert: Alert) -> NotificationResult:
        """Send a user's alert the way they picked for its kind. `key` names this one alert: asked for twice within a day, it
        arrives once. Never raises."""
        key = SERVICE + key
        what = {"key": key, "user_id": user_id, "team_id": alert["team_id"], "kind": alert["kind"]}
        if not self.enabled:
            self._log.warning("alert_not_sent", reason="no notification service", **what)
            return NotificationResult(False, error="no notification service is set (NOTIFIER_URL)")
        message: notifier.Notification = {**alert, "user_id": user_id, "key": key, "by": "pick"}
        try:
            sent = self.send(message)
        except NoAnswer as none:
            self._log.error("alert_not_sent", reason=none.reason, error=none.error, **what)
            return NotificationResult(False, error=": ".join(filter(None, (none.reason, none.error))))
        self._log.info("alert_sent", devices=sent["devices"], email=sent["email"], off=sent["off"], **what)
        return NotificationResult(True, muted=sent["off"])


def notifier_from_settings() -> Notifier:
    token: Optional[str] = settings.notifier_token.get_secret_value() if settings.notifier_token else None
    return Notifier(settings.notifier_url, token)
