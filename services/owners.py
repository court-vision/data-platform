"""
Telling the app's owners (`OPS_ALERT_USER_IDS`) something at once, through the notification service (`notifier`, in the repo
gofer), which finds their devices and addresses and sends the push or the email.

Two things go this way: what Railway says broke, which has to arrive while the database is down, and news that asks for
nothing. Everything that is measured has its alert from the metrics proxy instead: declare a metric with its rule
(services/ops_checks.py).
"""

from __future__ import annotations

from typing import Any, Optional

from typestry import notifier

from core.settings import settings
from core.telemetry import scrub_string
from cv_core.logging import get_correlation_id
from services.service_client import NoAnswer, ServiceClient

SERVICE = "data-platform/"      # starts every key: all who use the notification service share them
TIMEOUT_SECONDS = 40.0          # it takes 35 at its slowest


def owner_ids(raw: Any) -> list[int]:
    """`OPS_ALERT_USER_IDS` as ids, in order and once each. Anything that isn't a whole number is
    left out (a typo must not take the service down), so `"11, 12"`, `"11,12,"` and `11` all work."""
    parts = str(raw if raw is not None else "").replace(";", ",").split(",")
    return list(dict.fromkeys(int(part) for part in map(str.strip, parts) if part.isdecimal()))


class Owners(ServiceClient):
    """The notification service, for the owners alone."""

    log_name = "owners"

    def tell(self, key: str, title: str, body: str, *, by: notifier.Way, url: str, tag: Optional[str] = None) -> bool:
        """Whether every owner was sent it. `key` names this one message: asked twice within a day, it arrives once. Never
        raises."""
        ids = owner_ids(settings.ops_alert_user_ids)
        if not self.enabled or not ids:
            self._log.info("owners_not_told", key=key, reason="nobody to tell" if self.enabled else "no notification service")
            return False
        told = 0
        for user_id in ids:
            message: notifier.Notification = {
                "user_id": user_id, "key": SERVICE + key, "tag": SERVICE + (tag or key), "by": by, "title": title,
                "body": scrub_string(body), "url": url}
            try:
                sent = self.ask(notifier.SEND, message, TIMEOUT_SECONDS, get_correlation_id())
            except NoAnswer as none:
                self._log.error("owner_not_told", key=key, user_id=user_id, reason=none.reason, error=none.error)
                continue
            told += 1
            self._log.info("owner_told", key=key, user_id=user_id, devices=sent["devices"], email=sent["email"])
        return told == len(ids)


def tell(key: str, title: str, body: str, *, by: notifier.Way, url: str, tag: Optional[str] = None) -> bool:
    token = settings.notifier_token.get_secret_value() if settings.notifier_token else None
    return Owners(settings.notifier_url, token).tell(key, title, body, by=by, url=url, tag=tag)
