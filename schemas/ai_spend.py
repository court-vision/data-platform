"""
AI spend page schemas: what Dime and the analyst spend, and the caps they run under.

The backend owns the spend ledger, the caps and every model call; this platform only
shows them and passes a cap change on. The report, the bill check and a cap are the
backend's own types (its contract, `typestry.backend_jobs`), so the dashboard's come
from the same place. Money is in millionths of a dollar (micros) except a cap's
`monthly_usd`, the dollars typed on the page. Days are UTC, the calendar the monthly
caps reset on.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Optional

from pydantic import Field
from typestry import backend_jobs

from schemas.common import ApiModel


class AiSpendResponse(ApiModel):
    """Response for GET /v1/dashboard/ai-spend."""

    status: str
    message: str
    data: backend_jobs.AiSpendReport


class AiCapRequest(ApiModel):
    """Set a line's monthly cap (no `user_id`), the whole app's (`line` app), or one
    user's on the desk or autopilot line. `monthly_usd` null clears it: the backend's
    default applies again."""

    line: backend_jobs.AiCapLine
    user_id: Optional[int] = Field(None, ge=1)
    monthly_usd: Optional[Decimal] = Field(None, ge=0, le=1000, max_digits=6, decimal_places=2)
    author: Optional[str] = Field(None, max_length=80)


class AiCapResponse(ApiModel):
    """Response for PUT /v1/dashboard/ai-spend/caps."""

    status: str
    message: str
    data: backend_jobs.AiCapData


class AiBillResponse(ApiModel):
    """Response for GET /v1/dashboard/ai-spend/bill."""

    status: str
    message: str
    data: backend_jobs.AiBill
