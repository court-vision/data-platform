"""
Ops alert notifier — the app's owners (push and email) and/or one Discord (or
Slack) incoming webhook for #cv-alerts.

    from services.alert_service import AlertEvent, get_alert_service

    get_alert_service().notify(AlertEvent(
        key="pipeline_failed:live_game_stats",
        severity="critical",
        title="Pipeline failed: Live Game Stats",
        body="NetworkError: NBA live BoxScore timeout",
        fields={"run_id": "...", "pipeline": "live_game_stats"},
        dedupe=timedelta(hours=6),
    ))

Behaviour:

- **Two destinations, either or both.** `OPS_ALERT_USER_IDS` (usr.users ids)
  names who hears about it through the app's own sender
  (cv_core.notifications): a critical alert and its "recovered" note push to
  every device the owner turned push on for, and email when no device takes
  it; a warning emails, and so does a notice: something the app did by itself
  that the owner should know of and need not act on. A push carries the alert's key as its tag, so the
  "recovered" note replaces the alert on the phone. `ALERT_WEBHOOK_URL` posts
  every alert to Discord or Slack.
- **No-op with neither.** Both are set on production only; locally and in tests
  nothing is sent. `ALERTS_ENABLED=false` silences both.
- **Never raises.** A failed POST or send is one `alert_send_failed` warning;
  callers (pipeline threads, request handlers, the health endpoint) are never
  affected, and one destination failing doesn't stop the other.
- **Dedupe is in-memory and per process.** `{key: last_attempt_at}`; an event
  whose `key` was sent less than `event.dedupe` ago is dropped. The private
  and public uvicorn processes keep separate maps, and the map is empty after
  a restart, so a crash-looping service can re-send once per restart —
  Railway's "crashed" webhook is the primary signal there. The dedupe stamp is
  recorded before the POST so a dead webhook cannot turn every event into a
  5 s stall.
- **Sync.** `notify` blocks for at most `WEBHOOK_TIMEOUT_S`; async callers use
  `notify_async` (`asyncio.to_thread`).
- `recovered(key, ...)` posts a green "recovered" note and clears `key`'s
  dedupe stamp so the next occurrence alerts again (cron streaks use it).

Tests swap the singleton: `monkeypatch.setattr(services.alert_service, "_service", fake)`.

The event catalogue (what fires, thresholds, dedupe windows) is in README.md
under "Alerting".
"""

from __future__ import annotations

import asyncio
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Literal, Mapping, Optional

import httpx

from cv_core.logging import get_logger
from core.settings import settings as default_settings
from core.telemetry import scrub_string

Severity = Literal["info", "notice", "warning", "critical"]

WEBHOOK_TIMEOUT_S = 5.0

# Discord embed colours (decimal RGB): green / blue / amber / red.
COLOURS: dict[str, int] = {"info": 0x2ECC71, "notice": 0x3498DB, "warning": 0xF39C12, "critical": 0xE74C3C}
LABELS: dict[str, str] = {"info": "[RECOVERED]", "notice": "[NEWS]", "warning": "[WARNING]", "critical": "[CRITICAL]"}

# Discord embed limits.
_TITLE_MAX = 256
_DESCRIPTION_MAX = 4096
_FIELD_NAME_MAX = 256
_FIELD_VALUE_MAX = 1024
_FOOTER_MAX = 2048
_FIELDS_MAX = 25

PostFn = Callable[[str, dict], None]

# Delivers one alert to the owners named (user ids); the default is `_deliver_to_owners`.
DeliverFn = Callable[[list[int], "AlertEvent", datetime, str], None]

# How an alert reaches an owner, by severity: a push (email when no device takes
# it) for something broken and its recovery, an email for something to look at or know of.
PUSH_SEVERITIES = frozenset({"critical", "info"})
# The `kind` on an ops push (not one of the user alert kinds: no setting picks it).
OPS_PUSH_KIND = "ops"
# Where an ops email points for the details.
DASHBOARD_URL = "https://data.courtvision.dev"


@dataclass(frozen=True)
class AlertEvent:
    """One alert. `key` identifies the condition for dedupe (e.g. `pipeline_failed:<name>`)."""

    key: str
    severity: Severity
    title: str
    body: str = ""
    fields: Mapping[str, Any] = field(default_factory=dict)
    dedupe: timedelta = timedelta(hours=1)


def _clip(text: str, limit: int) -> str:
    text = text or ""
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _format_value(value: Any) -> str:
    if value is None or value == "":
        return "—"
    if isinstance(value, float):
        return f"{value:.3g}"
    if isinstance(value, (dict, list, tuple)):
        return ", ".join(f"{k}={v}" for k, v in value.items()) if isinstance(value, dict) else ", ".join(map(str, value))
    return str(value)


def discord_payload(event: AlertEvent, now: datetime, footer: str) -> dict:
    fields = [
        {"name": _clip(str(name), _FIELD_NAME_MAX), "value": _clip(scrub_string(_format_value(value)), _FIELD_VALUE_MAX), "inline": True}
        for name, value in list(event.fields.items())[:_FIELDS_MAX]
    ]
    embed = {
        "title": _clip(f"{LABELS[event.severity]} {event.title}", _TITLE_MAX),
        "description": _clip(scrub_string(event.body), _DESCRIPTION_MAX),
        "color": COLOURS[event.severity],
        "fields": fields,
        "timestamp": now.isoformat(),
        "footer": {"text": _clip(footer, _FOOTER_MAX)},
    }
    return {"embeds": [embed]}


def slack_payload(event: AlertEvent, now: datetime, footer: str) -> dict:
    lines = [f"*{LABELS[event.severity]} {event.title}*"]
    if event.body:
        lines.append(scrub_string(event.body))
    lines += [f"• {name}: {scrub_string(_format_value(value))}" for name, value in event.fields.items()]
    lines.append(f"_{footer} · {now:%Y-%m-%d %H:%M} UTC_")
    return {"text": "\n".join(lines)}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def parse_user_ids(raw: Any) -> list[int]:
    """`OPS_ALERT_USER_IDS` as ids, in order and once each. Anything that isn't a whole number is
    left out (a typo must not take the service down), so `"11, 12"`, `"11,12,"` and `11` all work."""
    if raw is None:
        return []
    if isinstance(raw, int):
        return [raw]
    ids: list[int] = []
    for part in str(raw).replace(";", ",").split(","):
        part = part.strip()
        if part.isdecimal() and int(part) not in ids:
            ids.append(int(part))
    return ids


class AlertService:
    """Sends `AlertEvent`s to the owners and/or the webhook, with per-key dedupe."""

    def __init__(
        self,
        settings: Any = default_settings,
        post: Optional[PostFn] = None,
        deliver: Optional[DeliverFn] = None,
    ):
        self._settings = settings
        self._post: PostFn = post or self._post_webhook
        self._deliver: DeliverFn = deliver or _deliver_to_owners
        self._last_sent: dict[str, datetime] = {}
        self._lock = threading.Lock()
        self._log = get_logger("alerts")

    # ---- configuration -------------------------------------------------------

    @property
    def enabled(self) -> bool:
        return bool(self._settings.alerts_enabled and (self._webhook_url() or self.owners()))

    def _webhook_url(self) -> str:
        url = getattr(self._settings, "alert_webhook_url", None)
        return url.get_secret_value() if url else ""

    def owners(self) -> list[int]:
        """Who hears about alerts through the app (`OPS_ALERT_USER_IDS`)."""
        return parse_user_ids(getattr(self._settings, "ops_alert_user_ids", ""))

    def _footer(self) -> str:
        return f"{self._settings.environment} · {self._settings.version}"

    def build_payload(self, event: AlertEvent, now: Optional[datetime] = None) -> dict:
        now = now or _now()
        if (self._settings.alert_webhook_format or "discord").lower() == "slack":
            return slack_payload(event, now, self._footer())
        return discord_payload(event, now, self._footer())

    # ---- sending -------------------------------------------------------------

    def notify(self, event: AlertEvent) -> bool:
        """Send `event` unless alerts are off or `event.key` is inside its dedupe window.

        Returns True when it reached at least one destination. Never raises.
        """
        try:
            if not self.enabled:
                self._log.debug("alert_skipped", key=event.key, reason="alerts_disabled")
                return False

            now = _now()
            with self._lock:
                last = self._last_sent.get(event.key)
                if last is not None and now - last < event.dedupe:
                    self._log.info("alert_deduped", key=event.key, last_sent_at=last.isoformat(),
                                   dedupe_seconds=int(event.dedupe.total_seconds()))
                    return False
                self._last_sent[event.key] = now

            sent_to = []
            url = self._webhook_url()
            if url and self._send("webhook", event, lambda: self._post(url, self.build_payload(event, now))):
                sent_to.append("webhook")
            owners = self.owners()
            if owners and self._send("owners", event, lambda: self._deliver(owners, event, now, self._footer())):
                sent_to.append("owners")
            if not sent_to:
                return False
            self._log.info("alert_sent", key=event.key, severity=event.severity, title=event.title,
                           sent_to=sent_to)
            return True
        except Exception as exc:  # alerting must never break the caller
            self._log.warning("alert_send_failed", key=event.key, error=type(exc).__name__,
                              detail=scrub_string(str(exc))[:200])
            return False

    def _send(self, destination: str, event: AlertEvent, send: Callable[[], None]) -> bool:
        """One destination's send; a failure is logged and leaves the other destination alone."""
        try:
            send()
            return True
        except Exception as exc:
            self._log.warning("alert_send_failed", key=event.key, destination=destination,
                              error=type(exc).__name__, detail=scrub_string(str(exc))[:200])
            return False

    async def notify_async(self, event: AlertEvent) -> bool:
        return await asyncio.to_thread(self.notify, event)

    def recovered(self, key: str, title: str, body: str = "", fields: Optional[Mapping[str, Any]] = None) -> bool:
        """Post a green "recovered" note for `key` and clear its dedupe stamp."""
        with self._lock:
            self._last_sent.pop(key, None)
        return self.notify(AlertEvent(
            key=f"{key}:recovered",
            severity="info",
            title=title,
            body=body,
            fields=dict(fields or {}),
            dedupe=timedelta(0),
        ))

    def last_sent_at(self, key: str) -> Optional[datetime]:
        with self._lock:
            return self._last_sent.get(key)

    def reset(self) -> None:
        """Forget every dedupe stamp (tests)."""
        with self._lock:
            self._last_sent.clear()

    @staticmethod
    def _post_webhook(url: str, payload: dict) -> None:
        with httpx.Client(timeout=WEBHOOK_TIMEOUT_S) as client:
            response = client.post(url, json=payload)
            response.raise_for_status()


# ---- the owners: push and email through the app's sender ------------------------


def push_tag(key: str) -> str:
    """One notification per condition on a device: the alert and its "recovered" note share it."""
    return "ops:" + key.removesuffix(":recovered")


def owner_push(event: AlertEvent) -> dict:
    """What an ops push shows: what happened as its title, the first line of the body as its text."""
    from cv_core.web_push import notification_payload

    first = next((line.strip() for line in (event.body or "").splitlines() if line.strip()), "")
    return notification_payload(
        event.title,
        scrub_string(first) or "Details are in the email and on the dashboard.",
        url="/",
        tag=push_tag(event.key),
        kind=OPS_PUSH_KIND,
    )


def owner_email(event: AlertEvent, now: datetime, footer: str) -> tuple[str, str]:
    """(subject, body) of an ops email: the alert, its fields and where to look."""
    subject = f"Court Vision ops: {LABELS[event.severity]} {event.title}"
    lines = [f"{LABELS[event.severity]} {event.title}", ""]
    if event.body:
        lines += [scrub_string(event.body), ""]
    for name, value in event.fields.items():
        lines.append(f"{name}: {scrub_string(_format_value(value))}")
    if event.fields:
        lines.append("")
    lines += [
        f"Dashboard: {DASHBOARD_URL}",
        f"{footer} · {now:%Y-%m-%d %H:%M} UTC · alert {event.key}",
    ]
    return subject, "\n".join(lines)


def _owner_email_address(user_id: int) -> Optional[str]:
    from cv_core.db.models.users import User
    from cv_core.db.alerts import connection

    with connection():
        user = User.get_or_none(User.user_id == user_id)
    return getattr(user, "email", None) or None


def _deliver_to_owners(user_ids: list[int], event: AlertEvent, now: datetime, footer: str) -> None:
    """Each owner: a critical alert or a recovery pushes to every device they turned push on for, and
    emails when no device took it (or they have none, no push key is set, or their devices couldn't
    be read); a warning emails. An email counts only when one can really go out (a sender with no
    Resend key only logs it). Raises when it reached nobody, so the caller logs the failure."""
    from cv_core.db.alerts import TableAlertStore
    from services.notification_service import NotificationService

    sender = NotificationService()
    store = TableAlertStore()
    log = get_logger("alerts")
    subject, body = owner_email(event, now, footer)
    reached = 0
    for user_id in user_ids:
        try:
            if event.severity in PUSH_SEVERITIES and sender.vapid_private_key:
                try:
                    devices = store.devices(user_id)
                    pushed = sum(1 for outcome in sender.push_to(devices, owner_push(event)) if outcome.ok)
                except Exception as exc:  # the email below still goes
                    pushed = 0
                    log.warning("ops_alert_push_failed", key=event.key, user_id=user_id,
                                error=type(exc).__name__, detail=scrub_string(str(exc))[:200])
                if pushed:
                    log.info("ops_alert_pushed", key=event.key, user_id=user_id, pushed=pushed)
                    reached += 1
                    continue
            if not sender.resend_api_key:
                log.warning("ops_alert_email_not_configured", key=event.key, user_id=user_id)
                continue
            address = _owner_email_address(user_id)
            if not address:
                log.warning("ops_alert_owner_unknown", key=event.key, user_id=user_id)
                continue
            # No user id: the sender's own routing (the user's picks) doesn't apply to ops alerts.
            result = sender.send_message(address, subject, body)
            if result.success:
                log.info("ops_alert_emailed", key=event.key, user_id=user_id)
                reached += 1
            else:
                log.warning("ops_alert_email_failed", key=event.key, user_id=user_id, error=result.error)
        except Exception as exc:
            log.warning("ops_alert_owner_failed", key=event.key, user_id=user_id, error=type(exc).__name__,
                        detail=scrub_string(str(exc))[:200])
    if not reached:
        raise RuntimeError(f"no owner reached ({len(user_ids)} named)")


# ---- cron streak thresholds ----------------------------------------------------


def cron_streak_threshold(job_name: str, settings: Any = default_settings) -> int:
    """Consecutive cron failures that trigger `cron_failure_streak` for `job_name`."""
    return int(settings.alert_cron_streak_thresholds.get(job_name, settings.alert_cron_streak_default_threshold))


# ---- module-level accessor -----------------------------------------------------

_service: Optional[AlertService] = None


def get_alert_service() -> AlertService:
    """The process-wide notifier (lazily created; tests replace `_service`)."""
    global _service
    if _service is None:
        _service = AlertService()
    return _service
