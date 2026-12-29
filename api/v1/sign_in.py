"""
Signing in to the ops dashboard, and out.

    POST /v1/dashboard/sign-in      {key}: the dashboard's key for a cookie that lasts 90 days
    POST /v1/dashboard/sign-out     takes the cookie back

core/dashboard_auth.py says what the cookie holds and which routes ask for it. Neither route reads the database, so the
page can be opened while that is down.
"""

import hmac

from fastapi import APIRouter, HTTPException, Response, Security
from pydantic import BaseModel, SecretStr

from core.dashboard_auth import COOKIE, LASTS, dashboard_key, from_the_page, new_session
from schemas.common import ApiStatus, BaseResponse

router = APIRouter(prefix="/dashboard", tags=["dashboard"], dependencies=[Security(from_the_page)])


class SignInReq(BaseModel):
    key: SecretStr


@router.post("/sign-in", response_model=BaseResponse)
async def sign_in(asked: SignInReq, response: Response) -> BaseResponse:
    key = dashboard_key()
    typed = asked.key.get_secret_value().strip().encode(errors="surrogatepass")     # JSON can carry half a character
    if not hmac.compare_digest(typed, key.encode()):
        raise HTTPException(status_code=401, detail="That isn't the dashboard's key")
    response.set_cookie(COOKIE, new_session(key), max_age=int(LASTS.total_seconds()), path="/",
                        secure=True, httponly=True, samesite="strict")
    return BaseResponse(status=ApiStatus.SUCCESS, message="Signed in")


@router.post("/sign-out", response_model=BaseResponse)
async def sign_out(response: Response) -> BaseResponse:
    response.delete_cookie(COOKIE, path="/", secure=True, httponly=True, samesite="strict")
    return BaseResponse(status=ApiStatus.SUCCESS, message="Signed out")
