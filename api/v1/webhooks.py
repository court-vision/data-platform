"""
Webhooks from outside services that report something broken.

Routes:
    POST /v1/webhooks/railway   — Railway's project webhook (deploys that failed, crashed or ran out of memory)

Railway signs nothing: the webhook carries `Authorization: Bearer <PIPELINE_API_TOKEN>` as a custom
header (set in the webhook form on Railway), checked like every trigger route. Each event that
says something broke becomes an ops alert (services.alert_service), deduped per service and kind,
so a crash loop is one alert, not one a restart. Anything else Railway sends (a deploy that went
live, a build starting) is answered 200 and dropped, so the webhook can be widened without a
change here. Served on the public port (data.courtvision.dev), where Railway reaches us.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Optional

from fastapi import APIRouter, Body, Security

from core.logging import get_logger
from core.pipeline_auth import verify_pipeline_token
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
    message = (details.get("commitMessage") or "").strip().splitlines()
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
    _: str = Security(verify_pipeline_token),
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
