"""
What this service tells the durable flows on Restate (Backboard row `restate-flows`): that something the
pricing engine reads was changed outside a flow, so the engine should price again.

    POST {RESTATE_INGRESS_URL}/Engine/nba/poke/send     idempotency-key: <one per poke>
                                                        x-cv-command: v1=<signature>  (cv_core.flows)

A flow pokes the engine as a step of its own (a night, a morning, a source's look, once what they ran is
stored), and gofer's clock does for live stats. Neither sees a change somebody makes by hand: a
forced post-game run, a backfill, a row fixed in the database. The first two poke it here when they end;
for the rest there is a button on the dashboard's Model page.

Every poke is one: they carry a key of their own, and one too many is a rerun that finds nothing moved. A
poke that is lost costs time, never the work: the engine prices again at the next change it hears of, and
at each day's turn.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator
from uuid import uuid4

import httpx  # noqa: TID251 Restate's client

from cv_core.logging import get_logger
from core.settings import settings
from cv_core import flows
from schemas.common import ApiStatus
from schemas.flows import ENGINE_POKE, Poke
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
    if not configured():
        log.info("engine_poke_not_configured", why=why)
        return False
    try:
        return await _poke(why)
    except Exception:       # an address that can't be read, say: the caller's own error must stay the one seen
        log.exception("engine_poke_failed", why=why)
        return False


async def _poke(why: str) -> bool:
    sent = flows.request(settings.restate_ingress_url or "", settings.pipeline_api_token.get_secret_value(),
                         ENGINE_POKE, ENGINE_KEY, Poke(why=why), idempotency_key=str(uuid4()), wait=False)
    last = ""
    async with httpx.AsyncClient(timeout=TIMEOUT) as http:
        for _ in range(SENDS):
            try:
                resp = await http.post(sent.url, content=sent.body, headers=sent.headers)
            except httpx.HTTPError as exc:
                last = f"{type(exc).__name__}: {exc}"
                continue
            if resp.status_code < 300:
                log.info("engine_poked", why=why)
                return True
            last = f"{resp.status_code}: {resp.text[:300]}"
            if resp.status_code not in (502, 503, 504):
                break
    log.warning("engine_poke_failed", why=why, error=last)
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
