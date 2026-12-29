from contextlib import asynccontextmanager
import logging
import os
from urllib.parse import urlparse

import uvicorn as uv
from fastapi import Depends, FastAPI, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

import src.authmodule.model  # noqa: F401 - register AuthModel on Base.metadata
import src.chatmodule.model  # noqa: F401 - register ChatModel & ChatMessageModel on Base.metadata
import src.utils.tools  # noqa: F401 - register InjectionAlert on Base.metadata
from src.authmodule.router import router as auth_router
from src.chatmodule.router import router as chat_router
from src.utils.auth import ACCESS_COOKIE_NAME
from src.utils.database import Base, engine, get_db
from src.utils.redis import get_redis, redis_client


logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI):
    async with engine.begin() as conn:
        if engine.dialect.name == "postgresql":
            await conn.execute(text("SELECT pg_advisory_xact_lock(74839201)"))

        await conn.run_sync(Base.metadata.create_all)

        if engine.dialect.name == "postgresql":
            await conn.execute(
                text(
                    "ALTER TABLE chats ADD COLUMN IF NOT EXISTS model VARCHAR(100) NOT NULL DEFAULT 'gemma-4-26b-a4b-it'"
                )
            )
            await conn.execute(
                text("ALTER TABLE chats ADD COLUMN IF NOT EXISTS repo_url VARCHAR(300)")
            )

    try:
        yield
    finally:
        await engine.dispose()
        await redis_client.aclose()


app = FastAPI(
    title="SpecGuard-Server",
    lifespan=lifespan,
)

cors_origins = [
    origin.strip()
    for origin in os.getenv("CORS_ORIGINS", "http://localhost:3000,http://localhost:5173").split(",")
    if origin.strip()
]


@app.middleware("http")
async def csrf_origin_check(request: Request, call_next):
    if request.method in {"POST", "PUT", "PATCH", "DELETE"} and request.cookies.get(ACCESS_COOKIE_NAME):
        origin = request.headers.get("origin")

        if not origin:
            referer = request.headers.get("referer")

            if referer:
                parsed = urlparse(referer)

                if parsed.scheme and parsed.netloc:
                    origin = f"{parsed.scheme}://{parsed.netloc}"

        host = request.headers.get("host")
        same_origin = f"{request.url.scheme}://{host}" if host else None
        sec_fetch_site = (request.headers.get("sec-fetch-site") or "").lower()

        origin_forbidden = bool(origin and origin not in cors_origins and origin != same_origin)
        cross_site_forbidden = bool(sec_fetch_site == "cross-site" and (not origin or origin not in cors_origins))

        if origin_forbidden or cross_site_forbidden:
            return JSONResponse(
                status_code=status.HTTP_403_FORBIDDEN,
                content={
                    "detail": {
                        "code": "CSRF_ORIGIN_REJECTED",
                        "message": "Request origin is not allowed",
                    }
                },
            )

    return await call_next(request)


app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth_router)
app.include_router(chat_router)


@app.get(
    path="/health",
    status_code=status.HTTP_200_OK,
)
async def health(
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    try:
        await db.execute(text("SELECT 1"))
        await redis.ping()

        return {
            "message": "Health Check Successful",
            "status": 200,
            "database": "ok",
            "redis": "ok",
        }

    except HTTPException:
        raise

    except Exception:
        logger.exception("Health check failed")

        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service Unavailable",
        )


if __name__ == "__main__":
    uv.run("main:app", host="0.0.0.0", port=5050, reload=True)
