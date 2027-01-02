"""
What this service tells the durable flows on Restate (Backboard row `restate-flows`): that something the
pricing engine reads was changed outside a flow, so the engine should price again, and that somebody wants a night's
pipelines run again.

    POST {RESTATE_INGRESS_URL}/Engine/nba/poke/send             idempotency-key: <one per call>
    POST {RESTATE_INGRESS_URL}/Plan/backfill%2F{night}/start/send
                                                                x-cv-command: v1=<signature>  (cv_core.flows)

A flow pokes the engine as a step of its own (a night, a morning, a source's look, once what they ran is
stored, a backfill of a whole night too), and gofer's clock does for live stats. Neither sees a change somebody makes
by hand: one pipeline run from the dashboard, a row fixed in the database. The first pokes it here when it ends;
for the rest there is a button on the dashboard's Model page.

Every poke is one: they carry a key of their own, and one too many is a rerun that finds nothing moved. A
poke that is lost costs time, never the work: the engine prices again at the next change it hears of, and
at each day's turn.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import date
from typing import AsyncIterator
from uuid import uuid4

import httpx  # noqa: TID251 Restate's client

from cv_core.logging import get_logger
from core.settings import settings
from cv_core import flows
from schemas.common import ApiStatus
from schemas.flows import ENGINE_POKE, PLAN_START, PlanName, Poke, StartPlan
from schemas.pipeline import PipelineResult

log = get_logger("flows_client")

# The one Engine object there is
ENGINE_KEY = "nba"
SENDS = 3              # the first send, and two more with the same idempotency key
TIMEOUT = httpx.Timeout(5.0, connect=3.0)


def configured() -> bool:
    return bool(settings.restate_ingress_url)


async def poke_engine(why: str) -> bool:
    """Have the pricing engine price again because of `why`. True once Restate has it. Never raises."""
    return await _tell("engine_poke", ENGINE_POKE, ENGINE_KEY, Poke(why=why))


async def start_plan(plan: PlanName, day: date, why: str) -> bool:
    """Have a plan run from the beginning. True once Restate has it. Never raises."""
    return await _tell("plan_start", PLAN_START, f"{plan}/{day.isoformat()}", StartPlan(why=why))


async def _tell(event: str, command: flows.Command, key: str, message: Poke | StartPlan) -> bool:
    if not configured():
        log.info(f"{event}_not_configured", key=key, why=message.why)
        return False
    try:
        return await _send(event, command, key, message)
    except Exception:       # an address that can't be read, say: the caller's own error must stay the one seen
        log.exception(f"{event}_failed", key=key, why=message.why)
        return False


async def _send(event: str, command: flows.Command, key: str, message: Poke | StartPlan) -> bool:
    sent = flows.request(settings.restate_ingress_url or "", settings.pipeline_api_token.get_secret_value(),
                         command, key, message, idempotency_key=str(uuid4()), wait=False)
    last = ""
    async with httpx.AsyncClient(timeout=TIMEOUT) as http:
        for _ in range(SENDS):
            try:
                resp = await http.post(sent.url, content=sent.body, headers=sent.headers)
            except httpx.HTTPError as exc:
                last = f"{type(exc).__name__}: {exc}"
                continue
            if resp.status_code < 300:
                log.info(f"{event}_sent", key=key, why=message.why)
                return True
            last = f"{resp.status_code}: {resp.text[:300]}"
            if resp.status_code not in (502, 503, 504):
                break
    log.warning(f"{event}_failed", key=key, why=message.why, error=last)
    return False


@asynccontextmanager
async def engine_told(why: str) -> AsyncIterator[list[PipelineResult]]:
    """Poke the engine when the block ends, also when it raises: what was written before that stands. The block
    can list the runs it made, and when another run's lock kept every one of them out, nothing was written."""
    ran: list[PipelineResult] = []
    wrote = True
    try:
        yield ran
        wrote = not ran or any(result.status != ApiStatus.SKIPPED for result in ran)
    finally:
        if wrote:
            await poke_engine(why)
