import os
from redis.asyncio import Redis, from_url
from collections.abc import AsyncGenerator

REDIS_URL = os.getenv("REDIS_URL")
if not REDIS_URL:
    raise ValueError("REDIS_URL environment variable is not set")

redis_client: Redis = from_url(
    REDIS_URL,
    decode_responses=True,
)


async def get_redis() -> AsyncGenerator[Redis, None]:
    yield redis_client
