import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Literal, cast

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import ExpiredSignatureError, JWTError, jwt


SECRET_KEY = os.getenv("SECRET_KEY")

if not SECRET_KEY:
    raise ValueError("SECRET_KEY environment variable is not set")


ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 30
REFRESH_TOKEN_EXPIRE_DAYS = 7

ACCESS_COOKIE_NAME = "access_token"
ACCESS_COOKIE_PATH = "/"
ACCESS_COOKIE_MAX_AGE = REFRESH_TOKEN_EXPIRE_DAYS * 86400
COOKIE_SECURE = os.getenv("COOKIE_SECURE", "false").strip().lower() == "true"

_raw_samesite = os.getenv("COOKIE_SAMESITE", "lax").strip().lower()

if _raw_samesite not in {"lax", "strict", "none"}:
    raise ValueError("COOKIE_SAMESITE must be one of: lax, strict, none")

if _raw_samesite == "none" and not COOKIE_SECURE:
    raise ValueError("COOKIE_SECURE must be true when COOKIE_SAMESITE is none")

COOKIE_SAMESITE = cast(Literal["lax", "strict", "none"], _raw_samesite)

bearer_scheme = HTTPBearer(auto_error=False)


def create_access_token(
    user_id: str | uuid.UUID,
    sid: str | None = None,
    expires_delta: timedelta | None = None,
) -> str:
    now = datetime.now(timezone.utc)

    payload = {
        "sub": str(user_id),
        "sid": sid or str(uuid.uuid4()),
        "type": "access",
        "iat": now,
        "exp": now + (expires_delta or timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)),
    }

    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)


def create_refresh_token(
    user_id: str | uuid.UUID,
    sid: str | None = None,
    expires_delta: timedelta | None = None,
) -> str:
    now = datetime.now(timezone.utc)

    payload = {
        "sub": str(user_id),
        "sid": sid or str(uuid.uuid4()),
        "type": "refresh",
        "iat": now,
        "exp": now + (expires_delta or timedelta(days=REFRESH_TOKEN_EXPIRE_DAYS)),
    }

    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)


async def get_current_user(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> str:
    token = request.cookies.get(ACCESS_COOKIE_NAME)

    if not token and credentials is not None and credentials.scheme.lower() == "bearer":
        token = credentials.credentials

    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"code": "TOKEN_MISSING", "message": "Access token is missing"},
            headers={"WWW-Authenticate": "Bearer"},
        )

    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])

    except ExpiredSignatureError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"code": "TOKEN_EXPIRED", "message": "Access token has expired"},
            headers={"WWW-Authenticate": 'Bearer error="invalid_token", error_description="token_expired"'},
        )

    except JWTError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"code": "TOKEN_INVALID", "message": "Invalid access token"},
            headers={"WWW-Authenticate": 'Bearer error="invalid_token"'},
        )

    user_id = payload.get("sub")

    if payload.get("type") != "access" or not isinstance(user_id, str) or not user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"code": "TOKEN_INVALID", "message": "Invalid access token"},
            headers={"WWW-Authenticate": 'Bearer error="invalid_token"'},
        )

    return user_id
