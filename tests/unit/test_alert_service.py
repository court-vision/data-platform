"""
`services.alert_service`: a no-op without a webhook, per-key dedupe windows,
Discord embeds vs Slack text, a failing POST is swallowed, "recovered" clears
the dedupe stamp.
"""

from datetime import timedelta
from types import SimpleNamespace

import httpx
import pytest
from freezegun import freeze_time
from pydantic import SecretStr

from core.settings import settings
from services import alert_service as alert_module
from services.alert_service import AlertEvent, AlertService, cron_streak_threshold, get_alert_service

HOOK = "https://discord.test/api/webhooks/1/abc"


class Recorder:
    def __init__(self):
        self.calls = []

    def __call__(self, url, payload):
        self.calls.append((url, payload))


@pytest.fixture
def webhook(monkeypatch):
    monkeypatch.setattr(settings, "alert_webhook_url", SecretStr(HOOK))
    monkeypatch.setattr(settings, "alert_webhook_format", "discord")
    monkeypatch.setattr(settings, "alerts_enabled", True)


def _event(key="pipeline_failed:demo", dedupe=timedelta(hours=6), severity="critical"):
    return AlertEvent(
        key=key,
        severity=severity,
        title="Pipeline failed: Demo",
        body="ValueError: bad row",
        fields={"run_id": "r-1", "records_processed": 0, "date_override": None},
        dedupe=dedupe,
    )


@pytest.mark.unit
def test_noop_without_webhook_url(monkeypatch):
    monkeypatch.setattr(settings, "alert_webhook_url", None)
    monkeypatch.setattr(settings, "alerts_enabled", True)
    recorder = Recorder()
    service = AlertService(post=recorder)

    assert service.enabled is False
    assert service.notify(_event()) is False
    assert recorder.calls == []


@pytest.mark.unit
def test_noop_when_alerts_disabled(webhook, monkeypatch):
    monkeypatch.setattr(settings, "alerts_enabled", False)
    recorder = Recorder()
    assert AlertService(post=recorder).notify(_event()) is False
    assert recorder.calls == []


@pytest.mark.unit
def test_dedupes_the_same_key_inside_its_window(webhook):
    recorder = Recorder()
    service = AlertService(post=recorder)

    with freeze_time("2026-08-26T00:00:00Z") as clock:
        assert service.notify(_event()) is True
        assert service.notify(_event()) is False
        clock.tick(timedelta(hours=5, minutes=59))
        assert service.notify(_event()) is False
        clock.tick(timedelta(minutes=2))
        assert service.notify(_event()) is True

    assert len(recorder.calls) == 2


@pytest.mark.unit
def test_dedupe_is_per_key(webhook):
    recorder = Recorder()
    service = AlertService(post=recorder)
    assert service.notify(_event(key="pipeline_failed:a")) is True
    assert service.notify(_event(key="pipeline_failed:b")) is True
    assert len(recorder.calls) == 2


@pytest.mark.unit
def test_discord_embed_payload(webhook):
    recorder = Recorder()
    with freeze_time("2026-08-26T01:02:03Z"):
        AlertService(post=recorder).notify(_event())

    url, payload = recorder.calls[0]
    assert url == HOOK
    embed = payload["embeds"][0]
    assert embed["title"] == "[CRITICAL] Pipeline failed: Demo"
    assert embed["description"] == "ValueError: bad row"
    assert embed["color"] == 0xE74C3C
    assert embed["timestamp"] == "2026-08-26T01:02:03+00:00"
    assert embed["footer"] == {"text": "development · dev"}
    assert {"name": "run_id", "value": "r-1", "inline": True} in embed["fields"]
    assert {"name": "records_processed", "value": "0", "inline": True} in embed["fields"]
    assert {"name": "date_override", "value": "—", "inline": True} in embed["fields"]


@pytest.mark.unit
def test_warning_colour_and_footer_carry_environment_and_version(webhook, monkeypatch):
    monkeypatch.setattr(settings, "railway_environment_name", "production")
    monkeypatch.setattr(settings, "app_version", "abc1234def")
    recorder = Recorder()
    AlertService(post=recorder).notify(_event(severity="warning"))

    embed = recorder.calls[0][1]["embeds"][0]
    assert embed["title"].startswith("[WARNING]")
    assert embed["color"] == 0xF39C12
    assert embed["footer"]["text"] == "production · abc1234"


@pytest.mark.unit
def test_slack_text_payload(webhook, monkeypatch):
    monkeypatch.setattr(settings, "alert_webhook_format", "slack")
    recorder = Recorder()
    with freeze_time("2026-08-26T01:02:03Z"):
        AlertService(post=recorder).notify(_event())

    payload = recorder.calls[0][1]
    assert list(payload) == ["text"]
    text = payload["text"]
    assert text.startswith("*[CRITICAL] Pipeline failed: Demo*\nValueError: bad row\n")
    assert "• run_id: r-1" in text
    assert "development · dev · 2026-08-26 01:02 UTC" in text


@pytest.mark.unit
def test_secrets_in_the_body_are_scrubbed(webhook):
    recorder = Recorder()
    event = AlertEvent(key="k", severity="critical", title="t",
                       body="GET https://x/?espn_s2=SECRET&swid=ALSO failed", dedupe=timedelta(0))
    AlertService(post=recorder).notify(event)
    description = recorder.calls[0][1]["embeds"][0]["description"]
    assert "SECRET" not in description and "ALSO" not in description
    assert "espn_s2=[Filtered]" in description


@pytest.mark.unit
def test_post_failure_is_swallowed(webhook, monkeypatch):
    def boom(self, *args, **kwargs):
        raise httpx.ConnectError("connection refused")

    monkeypatch.setattr(httpx.Client, "post", boom)
    service = AlertService()  # the real httpx transport

    assert service.notify(_event()) is False  # no exception escapes
    assert service.last_sent_at("pipeline_failed:demo") is not None  # the attempt still counts for dedupe


@pytest.mark.unit
def test_real_transport_posts_json_and_raises_on_http_error(webhook, monkeypatch):
    seen = {}

    class FakeResponse:
        status_code = 204

        def raise_for_status(self):
            seen["raised"] = True

    def fake_post(self, url, json=None, **kwargs):
        seen["url"], seen["json"] = url, json
        return FakeResponse()

    monkeypatch.setattr(httpx.Client, "post", fake_post)
    assert AlertService().notify(_event()) is True
    assert seen["url"] == HOOK
    assert seen["json"]["embeds"][0]["title"] == "[CRITICAL] Pipeline failed: Demo"
    assert seen["raised"] is True


@pytest.mark.unit
def test_recovered_posts_green_and_clears_the_dedupe(webhook):
    recorder = Recorder()
    service = AlertService(post=recorder)
    key = "cron_failure_streak:deploy"

    assert service.notify(_event(key=key)) is True
    assert service.notify(_event(key=key)) is False  # deduped
    assert service.recovered(key, title="Cron job recovered: deploy", body="ok after 1 failure") is True
    assert service.last_sent_at(key) is None
    assert service.notify(_event(key=key)) is True  # a new streak alerts again

    recovered_embed = recorder.calls[1][1]["embeds"][0]
    assert recovered_embed["title"] == "[RECOVERED] Cron job recovered: deploy"
    assert recovered_embed["color"] == 0x2ECC71


@pytest.mark.unit
def test_get_alert_service_is_a_process_singleton(monkeypatch):
    monkeypatch.setattr(alert_module, "_service", None)
    assert get_alert_service() is get_alert_service()
    assert isinstance(get_alert_service(), AlertService)


@pytest.mark.unit
def test_cron_streak_thresholds():
    assert cron_streak_threshold("live-stats") == 9  # 45 s at the 5 s tick
    assert cron_streak_threshold("pre-game") == 3    # a flow's look: tried again after 30 s, then a minute
    assert cron_streak_threshold("schedule-sync") == 3
    assert cron_streak_threshold("deploy") == 1
    assert cron_streak_threshold("alert-test") == 2  # unknown jobs


@pytest.mark.unit
def test_the_streak_lookback_sees_past_every_threshold():
    """A streak is counted from the newest STREAK_LOOKBACK rows: a threshold at
    or over it could never alert, nor its recovery be told."""
    from api.v1.cron import STREAK_LOOKBACK
    from core.settings import settings

    thresholds = [*settings.alert_cron_streak_thresholds.values(), settings.alert_cron_streak_default_threshold]
    assert max(thresholds) < STREAK_LOOKBACK


# ---- the owners: push for something broken, email for something to look at ------


class Deliveries:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def __call__(self, user_ids, event, now, footer):
        self.calls.append((user_ids, event.key, footer))
        if self.fail:
            raise RuntimeError("no owner reached")


@pytest.fixture
def owners_only(monkeypatch):
    monkeypatch.setattr(settings, "alert_webhook_url", None)
    monkeypatch.setattr(settings, "ops_alert_user_ids", "11")
    monkeypatch.setattr(settings, "alerts_enabled", True)


@pytest.mark.unit
@pytest.mark.parametrize("raw, ids", [
    ("", []), (None, []), ("11", [11]), (" 11, 12 ", [11, 12]), ("11,12,", [11, 12]),
    ("11;12", [11, 12]), ("11,eleven,11", [11]), (11, [11]), ("11,\u00b2", [11]),
])
def test_parse_user_ids(raw, ids):
    assert alert_module.parse_user_ids(raw) == ids


@pytest.mark.unit
def test_owners_alone_turn_alerts_on(owners_only):
    deliveries = Deliveries()
    recorder = Recorder()
    service = AlertService(post=recorder, deliver=deliveries)

    assert service.enabled is True
    assert service.notify(_event()) is True
    assert deliveries.calls == [([11], "pipeline_failed:demo", "development · dev")]
    assert recorder.calls == []  # no webhook set


@pytest.mark.unit
def test_owners_follow_the_off_switch_and_dedupe(owners_only, monkeypatch):
    deliveries = Deliveries()
    service = AlertService(deliver=deliveries)
    assert service.notify(_event()) is True
    assert service.notify(_event()) is False  # deduped
    monkeypatch.setattr(settings, "alerts_enabled", False)
    assert service.notify(_event(key="pipeline_failed:other")) is False
    assert len(deliveries.calls) == 1


@pytest.mark.unit
def test_one_destination_failing_leaves_the_other(webhook, monkeypatch):
    monkeypatch.setattr(settings, "ops_alert_user_ids", "11")

    def boom(url, payload):
        raise httpx.ConnectError("discord down")

    deliveries = Deliveries()
    assert AlertService(post=boom, deliver=deliveries).notify(_event()) is True
    assert len(deliveries.calls) == 1

    recorder = Recorder()
    assert AlertService(post=recorder, deliver=Deliveries(fail=True)).notify(_event()) is True
    assert len(recorder.calls) == 1

    assert AlertService(post=boom, deliver=Deliveries(fail=True)).notify(_event()) is False


class FakeOutcome:
    def __init__(self, ok):
        self.ok = ok


class FakeSender:
    """The app's sender as `_deliver_to_owners` uses it: push to devices, an email by address."""

    instances = []

    def __init__(self, vapid="key", push_ok=True, email_ok=True, resend="re_key"):
        self.vapid_private_key = vapid
        self.resend_api_key = resend
        self.push_ok = push_ok
        self.email_ok = email_ok
        self.pushes = []
        self.emails = []

    def push_to(self, devices, payload):
        self.pushes.append((list(devices), payload))
        return [FakeOutcome(self.push_ok) for _ in devices]

    def send_message(self, to, subject, body, **kwargs):
        self.emails.append((to, subject, body, kwargs))
        return SimpleNamespace(success=self.email_ok, error=None if self.email_ok else "resend down")


class FakeStore:
    def __init__(self, devices):
        self._devices = devices

    def devices(self, user_id):
        if self._devices is None:
            raise RuntimeError("push_subscriptions unreadable")
        return self._devices.get(user_id, [])


@pytest.fixture
def owner_world(monkeypatch):
    """`_deliver_to_owners` with the sender, the device table and the users table faked."""
    from cv_core.db import alerts as shared_alerts
    from services import notification_service

    world = SimpleNamespace(sender=FakeSender(), devices={11: ["phone", "laptop"]},
                            emails={11: "owner@example.test", 12: "other@example.test"})
    monkeypatch.setattr(notification_service, "NotificationService", lambda: world.sender)
    monkeypatch.setattr(shared_alerts, "TableAlertStore", lambda: FakeStore(world.devices))
    monkeypatch.setattr(alert_module, "_owner_email_address", lambda user_id: world.emails.get(user_id))
    return world


def _deliver(event, ids=(11,)):
    from datetime import datetime, timezone

    alert_module._deliver_to_owners(list(ids), event, datetime(2026, 12, 20, 7, 0, tzinfo=timezone.utc),
                                    "production · abc1234")


@pytest.mark.unit
def test_critical_pushes_to_every_device_and_sends_no_email(owner_world):
    _deliver(_event())

    [(devices, payload)] = owner_world.sender.pushes
    assert devices == ["phone", "laptop"]
    assert payload["title"] == "Pipeline failed: Demo"
    assert payload["body"] == "ValueError: bad row"
    assert payload["tag"] == "ops:pipeline_failed:demo"
    assert payload["kind"] == "ops"
    assert payload["url"] == "/"
    assert owner_world.sender.emails == []


@pytest.mark.unit
def test_recovered_note_replaces_the_alert_on_the_phone(owner_world):
    _deliver(AlertEvent(key="cron_failure_streak:post-game:recovered", severity="info",
                        title="Cron job recovered: post-game", body="ok", dedupe=timedelta(0)))
    assert owner_world.sender.pushes[0][1]["tag"] == "ops:cron_failure_streak:post-game"


@pytest.mark.unit
@pytest.mark.parametrize("case", ["no device", "push refused", "no push key", "devices unreadable"])
def test_critical_emails_when_no_device_takes_it(owner_world, case):
    if case == "no device":
        owner_world.devices = {}
    elif case == "push refused":
        owner_world.sender.push_ok = False
    elif case == "no push key":
        owner_world.sender.vapid_private_key = None
    else:
        owner_world.devices = None

    _deliver(_event())

    [(to, subject, body, kwargs)] = owner_world.sender.emails
    assert to == "owner@example.test"
    assert subject == "Court Vision ops: [CRITICAL] Pipeline failed: Demo"
    assert "ValueError: bad row" in body and "run_id: r-1" in body
    assert "https://data.courtvision.dev" in body and "production · abc1234" in body
    assert kwargs == {}  # no user id: the owner's alert picks don't route ops alerts


@pytest.mark.unit
def test_warning_only_emails(owner_world):
    _deliver(_event(severity="warning"))
    _deliver(_event(severity="notice"))
    assert owner_world.sender.pushes == []
    assert [email[1].split("] ")[0] for email in owner_world.sender.emails] == [
        "Court Vision ops: [WARNING", "Court Vision ops: [NEWS"]


@pytest.mark.unit
def test_every_owner_hears_and_one_unknown_does_not_stop_the_rest(owner_world):
    _deliver(_event(severity="warning"), ids=(99, 11, 12))
    assert [email[0] for email in owner_world.sender.emails] == ["owner@example.test", "other@example.test"]


@pytest.mark.unit
def test_an_email_that_would_only_be_logged_reaches_nobody(owner_world):
    # without a Resend key the sender "succeeds" by logging the email: that is no delivery
    owner_world.sender.resend_api_key = None
    with pytest.raises(RuntimeError):
        _deliver(_event(severity="warning"))
    owner_world.devices = {}
    with pytest.raises(RuntimeError):
        _deliver(_event())
    assert owner_world.sender.emails == []

    # a push still counts
    owner_world.devices = {11: ["phone"]}
    _deliver(_event())
    assert owner_world.sender.pushes[-1][0] == ["phone"] and owner_world.sender.emails == []


@pytest.mark.unit
def test_reaching_nobody_raises_so_the_service_logs_it(owner_world):
    owner_world.sender.email_ok = False
    with pytest.raises(RuntimeError):
        _deliver(_event(severity="warning"))
    with pytest.raises(RuntimeError):
        _deliver(_event(), ids=(99,))
