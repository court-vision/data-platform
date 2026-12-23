"""
Webhooks from outside services that report something broken.

Routes:
    POST /v1/webhooks/railway   — Railway's project webhook (deploys that failed, crashed or ran out of memory)

Railway signs nothing: the webhook carries `Authorization: Bearer <RAILWAY_WEBHOOK_TOKEN>` as a
custom header (set in the webhook form on Railway). That token is the route's own and the only one
it takes: the pipeline token, which starts pipelines, never goes to Railway, and the webhook's can
be changed without touching anything else. Each event that says something broke becomes an ops
alert (services.alert_service), deduped per service and kind, so a crash loop is one alert, not
one a restart. Anything else Railway sends (a deploy that went live, a build starting) is answered
200 and dropped, so the webhook can be widened without a change here. Served on the public port
(data.courtvision.dev), where Railway reaches us, and without the per-request database connection
(core.db_middleware): the alert still goes to a Discord webhook while Postgres is down, and owner
delivery opens its own connections on its worker thread.
"""

from __future__ import annotations

import hmac
from datetime import timedelta
from typing import Any, Optional

from fastapi import APIRouter, Body, HTTPException, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from cv_core.logging import get_logger
from core.settings import settings
from services.alert_service import AlertEvent, get_alert_service

router = APIRouter(prefix="/webhooks", tags=["webhooks"])
log = get_logger("webhooks")

# Railway's event type -> what the alert says happened. Every one is critical: the service is
# down or a push never went live.
RAILWAY_ALERTS: dict[str, str] = {
    "Deployment.failed": "Deploy failed",
    "Deployment.crashed": "Service crashed",
    "Deployment.oom_killed": "Service ran out of memory",
}
# A crash loop sends one event a restart: one alert per service and kind in this window.
RAILWAY_DEDUPE = timedelta(minutes=30)

_bearer = HTTPBearer(auto_error=False)


def verify_railway_token(credentials: Optional[HTTPAuthorizationCredentials] = Security(_bearer)) -> None:
    """The webhook's own token (`RAILWAY_WEBHOOK_TOKEN`): 503 while it isn't set, 401 for anything
    else, including the pipeline token."""
    secret = settings.railway_webhook_token
    expected = secret.get_secret_value() if secret else ""
    if not expected:
        raise HTTPException(status_code=503, detail="RAILWAY_WEBHOOK_TOKEN is not set")
    given = credentials.credentials if credentials else ""
    if not given or not hmac.compare_digest(given.encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="Invalid webhook token")


def _name(resource: dict, part: str) -> Optional[str]:
    value = resource.get(part)
    return value.get("name") if isinstance(value, dict) else None


def railway_alert(payload: dict[str, Any]) -> Optional[AlertEvent]:
    """The ops alert a Railway webhook payload stands for, or None when it reports nothing broken
    (or comes from a PR's preview environment)."""
    kind = payload.get("type")
    what = RAILWAY_ALERTS.get(kind) if isinstance(kind, str) else None
    if what is None:
        return None
    resource = payload.get("resource") if isinstance(payload.get("resource"), dict) else {}
    environment = resource.get("environment") if isinstance(resource.get("environment"), dict) else {}
    if environment.get("isEphemeral"):
        return None
    details = payload.get("details") if isinstance(payload.get("details"), dict) else {}
    service = _name(resource, "service") or "a service"
    env_name = environment.get("name")
    commit = details.get("commitHash")
    raw_message = details.get("commitMessage")
    message = raw_message.strip().splitlines() if isinstance(raw_message, str) else []
    body = f"Railway reports {what.lower()} on {service}" + (f" ({env_name})." if env_name else ".")
    if message:
        body += f" Commit: {message[0][:120]}"
    deployment = resource.get("deployment") if isinstance(resource.get("deployment"), dict) else {}
    return AlertEvent(
        key=f"railway:{kind}:{env_name or 'unknown'}:{service}",
        severity="critical",
        title=f"{what}: {service}" + ("" if env_name in (None, "production") else f" ({env_name})"),
        body=body,
        fields={
            "service": service,
            "environment": env_name,
            "event": kind,
            "commit": commit[:7] if isinstance(commit, str) else None,
            "branch": details.get("branch"),
            "deployment": deployment.get("id"),
            "at": payload.get("timestamp"),
        },
        dedupe=RAILWAY_DEDUPE,
    )


@router.post("/railway")
async def railway_webhook(
    payload: dict[str, Any] = Body(...),
    _: None = Security(verify_railway_token),
) -> dict:
    """One Railway event. 200 whatever it was (Railway retries anything else, three times)."""
    event = railway_alert(payload)
    if event is None:
        log.info("railway_webhook_ignored", type=payload.get("type"))
        return {"status": "success", "message": "nothing to alert on", "data": {"alerted": False}}
    sent = await get_alert_service().notify_async(event)
    log.warning("railway_webhook_alert", type=payload.get("type"), key=event.key, sent=sent)
    return {"status": "success", "message": "alerted" if sent else "alert not sent (off or deduped)",
            "data": {"alerted": sent}}
