"""
Webhooks from outside services that report something broken.

Routes:
    POST /v1/webhooks/railway   — Railway's project webhook (deploys that failed, crashed or ran out of memory)

Railway signs nothing: the webhook carries `Authorization: Bearer <RAILWAY_WEBHOOK_TOKEN>` as a
custom header (set in the webhook form on Railway). That token is the route's own and the only one
it takes: the pipeline token, which starts pipelines, never goes to Railway, and the webhook's can
be changed without touching anything else. Each event that says something broke goes to the owners
at once (services.clients.owners), one push per service and kind every half hour, so a crash loop is not a
push a restart. Anything else Railway sends (a deploy that went live, a build starting) is answered
200 and dropped, so the webhook can be widened without a change here. Served on the public port
(data.courtvision.dev), where Railway reaches us, and without the per-request database connection
(core.db_middleware): neither this nor the notification service needs Postgres to be up. When the
owners couldn't be told it answers 503, and Railway sends the event again, three times.
"""

from __future__ import annotations

import asyncio
import hmac
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import APIRouter, Body, HTTPException, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from cv_core.logging import get_logger
from core.settings import settings
from services.clients import owners

router = APIRouter(prefix="/webhooks", tags=["webhooks"])
log = get_logger("webhooks")

# Railway's event type -> what the owners are told happened: the service is down, or a push never
# went live.
RAILWAY_ALERTS: dict[str, str] = {
    "Deployment.failed": "Deploy failed",
    "Deployment.crashed": "Service crashed",
    "Deployment.oom_killed": "Service ran out of memory",
}
# A crash loop sends one event a restart: one push per service and kind in each of these
RAILWAY_SPELL_S = 30 * 60
PAGE = "https://data.courtvision.dev"       # where a tap on the push goes: it opens no other site than ours


@dataclass(frozen=True)
class Broke:
    """What a Railway event says broke, as the owners are told it. `what` names the problem, however often it is told."""

    what: str
    title: str
    body: str

    def key(self, now: datetime) -> str:
        return f"{self.what}/{int(now.timestamp()) // RAILWAY_SPELL_S}"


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


def railway_broke(payload: dict[str, Any]) -> Optional[Broke]:
    """What a Railway webhook payload says broke, or None when it reports nothing broken (or comes
    from a PR's preview environment)."""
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
    says = f"Railway reports {what.lower()} on {service}" + (f" ({env_name})." if env_name else ".")
    if message:
        says += f" Commit: {message[0][:120]}"
    lines = [says, ""]
    if isinstance(commit, str):
        lines.append(f"It is commit {commit[:7]}" + (f" on {details['branch']}." if details.get("branch") else "."))
    lines.append("What to do: open the service on Railway, https://railway.com/dashboard, and read the log of its last deploy.")
    return Broke(
        what=f"railway/{kind}/{env_name or 'unknown'}/{service}",
        title=f"{what}: {service}" + ("" if env_name in (None, "production") else f" ({env_name})"),
        body="\n".join(lines),
    )


@router.post("/railway")
async def railway_webhook(
    payload: dict[str, Any] = Body(...),
    _: None = Security(verify_railway_token),
) -> dict:
    """One Railway event. 200 unless the owners should hear of it and couldn't be told: Railway tries again then."""
    broke = railway_broke(payload)
    if broke is None:
        log.info("railway_webhook_ignored", type=payload.get("type"))
        return {"status": "success", "message": "nothing to tell", "data": {"told": False}}
    told = await asyncio.to_thread(owners.tell, broke.key(datetime.now(timezone.utc)), broke.title, broke.body,
                                   by="push", url=PAGE, tag=broke.what)
    log.warning("railway_webhook", type=payload.get("type"), what=broke.what, told=told)
    if not told:
        raise HTTPException(status_code=503, detail="The owners could not be told")
    return {"status": "success", "message": "the owners were told", "data": {"told": True}}
